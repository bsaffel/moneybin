"""Trusted Currency conversion loading from exact SQLMesh input frames."""

from __future__ import annotations

import importlib
import re
import typing as t
from collections.abc import Mapping
from datetime import UTC, date, datetime
from decimal import Decimal

import pandas as pd
import pytest

from moneybin.database import SQLMESH_ROOT, Database

pytestmark = pytest.mark.unit

_CANDIDATE_COLUMNS = (
    "source_shape",
    "transfer_pair_id",
    "from_transaction_id",
    "to_transaction_id",
    "from_account_id",
    "to_account_id",
    "from_date",
    "to_date",
    "from_amount",
    "from_currency",
    "to_amount",
    "to_currency",
    "from_source_type",
    "from_source_origin",
    "from_source_transaction_id",
    "to_source_type",
    "to_source_origin",
    "to_source_transaction_id",
    "candidate_updated_at",
)


class _FakeContext:
    """Minimal ExecutionContext whose exact frames are returned in query order."""

    def __init__(self, *frames: pd.DataFrame) -> None:
        self._frames = list(frames)
        self.queries: list[str] = []

    def resolve_table(self, name: str) -> str:
        return name

    def fetchdf(self, sql: str) -> pd.DataFrame:
        self.queries.append(sql)
        return self._frames.pop(0)


class _ProfileFreshnessContext:
    """Return both audit query shapes while the watermark implementation changes."""

    def __init__(
        self,
        profile: pd.DataFrame,
        generic_watermarks: pd.DataFrame,
        profile_audits: pd.DataFrame,
    ) -> None:
        self._profile = profile
        self._generic_watermarks = generic_watermarks
        self._profile_audits = profile_audits

    def fetchdf(self, sql: str) -> pd.DataFrame:
        normalized = " ".join(sql.lower().split())
        if "from app.profile_settings" in normalized:
            return self._profile
        if "select target_id, max(occurred_at)" in normalized:
            return self._generic_watermarks
        if "before_value::varchar" in normalized:
            return self._profile_audits
        raise AssertionError(f"unexpected freshness query: {normalized}")


class _DatabaseContext:
    """ExecutionContext subset that runs loader SQL against the test database."""

    def __init__(self, db: Database) -> None:
        self.db = db

    def resolve_table(self, name: str) -> str:
        return name

    def fetchdf(self, sql: str) -> pd.DataFrame:
        return self.db.execute(sql).fetchdf()


def _frame(*rows: Mapping[str, object]) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=t.cast(t.Any, _CANDIDATE_COLUMNS))


def _linked(**changes: object) -> dict[str, object]:
    row: dict[str, object] = {
        "source_shape": "linked_two_row",
        "transfer_pair_id": "decision-1",
        "from_transaction_id": "txn-out",
        "to_transaction_id": "txn-in",
        "from_account_id": "acct-usd",
        "to_account_id": "acct-eur",
        "from_date": "2026-03-16",
        "to_date": "2026-03-16",
        "from_amount": "-100.00",
        "from_currency": "USD",
        "to_amount": "90.00",
        "to_currency": "EUR",
        "from_source_type": "ofx",
        "from_source_origin": "source-a",
        "from_source_transaction_id": "native-out",
        "to_source_type": "plaid",
        "to_source_origin": "source-b",
        "to_source_transaction_id": "native-in",
        "candidate_updated_at": "2026-03-16T14:00:00+00:00",
    }
    row.update(changes)
    return row


def _single(**changes: object) -> dict[str, object]:
    row: dict[str, object] = {
        "source_shape": "single_row",
        "transfer_pair_id": None,
        "from_transaction_id": "txn-single",
        "to_transaction_id": None,
        "from_account_id": "acct-eur",
        "to_account_id": "acct-eur",
        "from_date": "2026-03-16",
        "to_date": "2026-03-16",
        "from_amount": "-80.00",
        "from_currency": "EUR",
        "to_amount": "100.00",
        "to_currency": "USD",
        "from_source_type": "ofx",
        "from_source_origin": "source-a",
        "from_source_transaction_id": "native-single",
        "to_source_type": "ofx",
        "to_source_origin": "source-a",
        "to_source_transaction_id": "native-single",
        "candidate_updated_at": "2026-03-16T14:00:00+00:00",
    }
    row.update(changes)
    return row


def _missing() -> dict[str, object]:
    return _linked(
        from_transaction_id=None,
        to_transaction_id=None,
        from_account_id=None,
        to_account_id=None,
        from_date=None,
        to_date=None,
        from_amount=None,
        from_currency=None,
        to_amount=None,
        to_currency=None,
    )


def _profile(
    currency: str | None = "USD", updated_at: str = "2026-01-01T00:00:00+00:00"
) -> pd.DataFrame:
    return pd.DataFrame({
        "home_currency": [currency],
        "profile_updated_at": [updated_at],
    })


def _profile_audits(*rows: Mapping[str, object]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "audit_id": f"synthetic-{index}",
                "actor": "test",
                "action": "profile.set",
                "operation_id": f"synthetic-op-{index}",
                **row,
            }
            for index, row in enumerate(rows)
        ],
        columns=t.cast(
            t.Any,
            (
                "audit_id",
                "actor",
                "action",
                "operation_id",
                "occurred_at",
                "before_value",
                "after_value",
            ),
        ),
    )


def _profile_watermarks(*rows: Mapping[str, object]) -> pd.DataFrame:
    return pd.DataFrame(
        rows,
        columns=t.cast(t.Any, ("target_id", "mutation_updated_at")),
    )


def _overrides(*rows: Mapping[str, object]) -> pd.DataFrame:
    return pd.DataFrame(
        rows,
        columns=t.cast(
            t.Any,
            (
                "from_currency",
                "to_currency",
                "rate_date",
                "rate",
                "rate_updated_at",
            ),
        ),
    )


def _provider_rates(*rows: Mapping[str, object]) -> pd.DataFrame:
    return pd.DataFrame(
        rows,
        columns=t.cast(
            t.Any,
            (
                "from_currency",
                "to_currency",
                "rate_date",
                "rate",
                "source_type",
                "loaded_at",
            ),
        ),
    )


def _rate_watermarks(*rows: Mapping[str, object]) -> pd.DataFrame:
    return pd.DataFrame(
        rows,
        columns=t.cast(t.Any, ("target_id", "mutation_updated_at")),
    )


def _context(
    *,
    linked: pd.DataFrame | None = None,
    missing: pd.DataFrame | None = None,
    single: pd.DataFrame | None = None,
    home_currency: str | None = "USD",
    profile_updated_at: str = "2026-01-01T00:00:00+00:00",
    profile_audits: pd.DataFrame | None = None,
    overrides: pd.DataFrame | None = None,
    provider_rates: pd.DataFrame | None = None,
    rate_watermarks: pd.DataFrame | None = None,
) -> _FakeContext:
    return _FakeContext(
        linked if linked is not None else _frame(),
        missing if missing is not None else _frame(),
        single if single is not None else _frame(),
        _profile(home_currency, profile_updated_at),
        profile_audits if profile_audits is not None else _profile_audits(),
        overrides if overrides is not None else _overrides(),
        provider_rates if provider_rates is not None else _provider_rates(),
        rate_watermarks if rate_watermarks is not None else _rate_watermarks(),
    )


def _load(context: _FakeContext) -> list[t.Any]:
    module = importlib.import_module("moneybin.currency_lots.sqlmesh_loader")
    return module.load_conversion_rows(t.cast(t.Any, context))


def _model_body(layer: str, name: str) -> str:
    """Return one shipped SQLMesh model query without its header."""
    raw = (SQLMESH_ROOT / "models" / layer / f"{name}.sql").read_text()
    return re.sub(r"^.*?\bMODEL\s*\(.*?\)\s*;\s*", "", raw, flags=re.DOTALL).strip()


def test_transfer_bridge_resolves_reused_source_ids_by_origin(db: Database) -> None:
    """A provider-native ID is scoped by its source connection."""
    db.execute("CREATE SCHEMA IF NOT EXISTS prep")
    db.execute(
        """
        CREATE OR REPLACE TABLE prep.int_transactions__matched (
            transaction_id VARCHAR,
            source_transaction_id VARCHAR,
            source_type VARCHAR,
            source_origin VARCHAR,
            account_id VARCHAR
        )
        """
    )
    db.execute(
        """
        CREATE OR REPLACE TABLE prep.int_transactions__merged (
            transaction_id VARCHAR,
            account_id VARCHAR,
            transaction_date DATE,
            amount DECIMAL(18, 2)
        )
        """
    )
    db.execute(
        """
        INSERT INTO prep.int_transactions__matched VALUES
            ('txn-a-correct', 'reused-out', 'plaid', 'item-correct', 'acct-out'),
            ('txn-z-wrong', 'reused-out', 'plaid', 'item-other', 'acct-out'),
            ('txn-credit', 'credit-id', 'plaid', 'item-credit', 'acct-in')
        """
    )
    db.execute(
        """
        INSERT INTO prep.int_transactions__merged VALUES
            ('txn-a-correct', 'acct-out', '2026-03-16'::DATE, -40.00),
            ('txn-z-wrong', 'acct-out', '2026-03-17'::DATE, -99.00),
            ('txn-credit', 'acct-in', '2026-03-16'::DATE, 50.00)
        """
    )
    db.execute(
        """
        INSERT INTO app.match_decisions (
            match_id, source_transaction_id_a, source_type_a, source_origin_a,
            source_transaction_id_b, source_type_b, source_origin_b,
            account_id, account_id_b, match_type, match_status, decided_by,
            decided_at
        ) VALUES (
            'decision-origin', 'reused-out', 'plaid', 'item-correct',
            'credit-id', 'plaid', 'item-credit', 'acct-out', 'acct-in',
            'transfer', 'accepted', 'user', CURRENT_TIMESTAMP
        )
        """
    )

    row = db.execute(_model_body("core", "bridge_transfers")).fetchone()

    assert row == (
        "decision-origin",
        "txn-a-correct",
        "txn-credit",
        0,
        Decimal("40.00"),
    )


def test_sent_currency_comes_from_canonical_account_for_single_row_shape(
    db: Database,
) -> None:
    """Merged terms stay authoritative while Account Currency completes rows."""
    db.execute(
        """
        CREATE OR REPLACE TABLE core.bridge_transfers (
            transfer_id VARCHAR,
            debit_transaction_id VARCHAR,
            credit_transaction_id VARCHAR
        )
        """
    )
    db.execute("CREATE SCHEMA IF NOT EXISTS prep")
    db.execute(
        """
        CREATE OR REPLACE TABLE prep.int_transactions__matched (
            transaction_id VARCHAR,
            source_transaction_id VARCHAR,
            source_type VARCHAR,
            source_origin VARCHAR,
            account_id VARCHAR
        )
        """
    )
    db.execute(
        """
        CREATE OR REPLACE TABLE prep.int_transactions__merged (
            transaction_id VARCHAR,
            account_id VARCHAR,
            transaction_date DATE,
            amount DECIMAL(18, 2),
            currency_code VARCHAR,
            conversion_from_date DATE,
            conversion_from_amount DECIMAL(18, 2),
            conversion_from_currency VARCHAR,
            to_amount DECIMAL(18, 2),
            to_currency VARCHAR,
            conversion_source_type VARCHAR,
            conversion_source_origin VARCHAR,
            conversion_source_transaction_id VARCHAR,
            loaded_at TIMESTAMPTZ
        )
        """
    )
    db.execute(
        """
        CREATE OR REPLACE TABLE core.fct_transactions (
            transaction_id VARCHAR,
            currency_code VARCHAR,
            updated_at TIMESTAMPTZ
        )
        """
    )
    db.execute(
        """
        INSERT INTO core.bridge_transfers VALUES
            ('decision-linked', 'txn-linked-out', 'txn-linked-in')
        """
    )
    db.execute(
        """
        INSERT INTO app.match_decisions (
            match_id, source_transaction_id_a, source_type_a, source_origin_a,
            source_transaction_id_b, source_type_b, source_origin_b,
            account_id, account_id_b, match_type, match_status, decided_by,
            decided_at
        ) VALUES (
            'decision-linked', 'native-linked-out', 'manual', 'user',
            'native-linked-in', 'manual', 'user', 'acct-usd', 'acct-eur',
            'transfer', 'accepted', 'user',
            '2026-03-16 13:00:00+00:00'::TIMESTAMPTZ
        )
        """
    )
    db.execute(
        """
        INSERT INTO prep.int_transactions__merged VALUES
            ('txn-linked-out', 'acct-usd', '2026-03-16'::DATE, -100.00,
             NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
             '2026-03-16 10:00:00+00:00'::TIMESTAMPTZ),
            ('txn-linked-in', 'acct-eur', '2026-03-16'::DATE, 90.00,
             NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
             '2026-03-16 11:00:00+00:00'::TIMESTAMPTZ),
            ('txn-single', 'acct-eur', '2026-03-17'::DATE, -80.00,
             NULL, '2026-03-17'::DATE, -80.00, NULL, 100.00, 'USD',
             'manual', 'user', 'native-single',
             '2026-03-17 12:00:00+00:00'::TIMESTAMPTZ),
            ('txn-missing-out', 'acct-eur', '2026-03-18'::DATE, -20.00,
             'EUR', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
             '2026-03-18 12:00:00+00:00'::TIMESTAMPTZ),
            ('txn-missing-in', 'acct-gbp', '2026-03-18'::DATE, 30.00,
             'GBP', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
             '2026-03-18 13:00:00+00:00'::TIMESTAMPTZ)
        """
    )
    db.execute(
        """
        INSERT INTO prep.int_transactions__matched VALUES
            ('txn-missing-out', 'native-missing-out', 'manual', 'user', 'acct-eur'),
            ('txn-missing-in', 'native-missing-in', 'manual', 'user', 'acct-gbp')
        """
    )
    # The loader reads the account base, whose updated_at folds only restating
    # stamps; the fact's updated_at below also folds curation and is never read.
    db.execute(
        """
        CREATE OR REPLACE TABLE prep.int_accounts__merged (
            account_id VARCHAR,
            currency_code VARCHAR,
            updated_at TIMESTAMPTZ,
            account_type_changed_at TIMESTAMPTZ,
            account_subtype_changed_at TIMESTAMPTZ
        )
        """
    )
    db.execute(
        """
        INSERT INTO prep.int_accounts__merged (account_id, currency_code, updated_at) VALUES
            ('acct-usd', 'USD', '2026-03-15 09:00:00'::TIMESTAMPTZ),
            ('acct-eur', 'EUR', '2026-03-19 09:00:00'::TIMESTAMPTZ)
        """
    )
    db.execute(
        """
        INSERT INTO core.fct_transactions VALUES
            ('txn-linked-out', 'USD', '2026-03-18 09:00:00+00:00'::TIMESTAMPTZ),
            ('txn-linked-in', 'EUR', '2026-03-18 10:00:00+00:00'::TIMESTAMPTZ),
            ('txn-single', 'EUR', '2026-03-19 09:00:00+00:00'::TIMESTAMPTZ),
            ('txn-missing-out', 'EUR', '2026-03-18 12:00:00+00:00'::TIMESTAMPTZ),
            ('txn-missing-in', 'GBP', '2026-03-18 13:00:00+00:00'::TIMESTAMPTZ)
        """
    )
    db.execute(
        """
        UPDATE app.profile_settings
        SET home_currency = 'USD', updated_at = '2026-03-01 09:00:00+00:00'::TIMESTAMPTZ
        WHERE scope = 'profile'
        """
    )

    module = importlib.import_module("moneybin.currency_lots.sqlmesh_loader")
    rows = module.load_conversion_rows(t.cast(t.Any, _DatabaseContext(db)))
    by_shape = {row.source_shape: row for row in rows}

    linked = by_shape["linked_two_row"]
    assert (linked.from_currency, linked.to_currency) == ("USD", "EUR")
    assert (linked.from_amount, linked.to_amount) == (
        Decimal("100.00"),
        Decimal("90.00"),
    )
    assert linked.from_source_transaction_id == "native-linked-out"
    assert linked.coverage_status == "complete"
    # Both legs inherit their Account Currency, so acct-eur's 03-19 stamp leads.
    assert str(linked.updated_at) == "2026-03-19 09:00:00+00:00"

    single = by_shape["single_row"]
    assert (single.from_currency, single.to_currency) == ("EUR", "USD")
    assert (single.from_amount, single.to_amount) == (
        Decimal("80.00"),
        Decimal("100.00"),
    )
    assert single.from_source_transaction_id == "native-single"
    assert single.coverage_status == "complete"
    assert str(single.updated_at) == "2026-03-19 09:00:00+00:00"

    db.execute(
        """
        UPDATE prep.int_accounts__merged
           SET currency_code = NULL,
               updated_at = '2026-03-20 09:00:00+00:00'::TIMESTAMPTZ
         WHERE account_id = 'acct-eur'
        """
    )

    cleared = {
        row.source_shape: row
        for row in module.load_conversion_rows(t.cast(t.Any, _DatabaseContext(db)))
    }["single_row"]
    assert cleared.from_currency is None
    assert cleared.coverage_reason == "unknown_currency"
    assert str(cleared.updated_at) == "2026-03-20 09:00:00+00:00"

    db.execute(
        """
        UPDATE core.fct_transactions
           SET currency_code = NULL,
               updated_at = '2026-03-21 09:00:00+00:00'::TIMESTAMPTZ
         WHERE transaction_id = 'txn-linked-in'
        """
    )

    cleared_linked = {
        row.source_shape: row
        for row in module.load_conversion_rows(t.cast(t.Any, _DatabaseContext(db)))
    }["linked_two_row"]
    assert cleared_linked.to_currency is None
    assert cleared_linked.coverage_reason == "unknown_currency"
    # The clear happened at the account's 03-20 stamp; the fact's later
    # updated_at is curation freshness, which a materialized row must not fold.
    assert str(cleared_linked.updated_at) == "2026-03-20 09:00:00+00:00"

    db.execute(
        """
        INSERT INTO app.audit_log (
            audit_id, occurred_at, actor, action, target_schema, target_table,
            target_id, operation_id
        ) VALUES (
            'audit-decision-linked', '2026-03-22 09:00:00+00:00'::TIMESTAMPTZ,
            'system', 'match.restore', 'app', 'match_decisions',
            'decision-linked', 'op-decision-linked'
        )
        """
    )

    restored_linked = {
        row.source_shape: row
        for row in module.load_conversion_rows(t.cast(t.Any, _DatabaseContext(db)))
    }["linked_two_row"]
    assert str(restored_linked.updated_at) == "2026-03-22 09:00:00+00:00"

    db.execute(
        """
        INSERT INTO app.match_decisions (
            match_id, source_transaction_id_a, source_type_a, source_origin_a,
            source_transaction_id_b, source_type_b, source_origin_b,
            account_id, account_id_b, match_type, match_status, decided_by,
            decided_at
        ) VALUES
            (
                'decision-missing-debit', 'native-missing-out', 'manual', 'user',
                'native-absent-in', 'manual', 'user', 'acct-eur', 'acct-absent',
                'transfer', 'accepted', 'user',
                '2026-03-16 14:00:00+00:00'::TIMESTAMPTZ
            ),
            (
                'decision-missing-credit', 'native-absent-out', 'manual', 'user',
                'native-missing-in', 'manual', 'user', 'acct-absent', 'acct-gbp',
                'transfer', 'accepted', 'user',
                '2026-03-16 15:00:00+00:00'::TIMESTAMPTZ
            )
        """
    )
    db.execute(
        """
        INSERT INTO app.audit_log (
            audit_id, occurred_at, actor, action, target_schema, target_table,
            target_id, operation_id
        ) VALUES (
            'audit-decision-missing-debit', '2026-03-23 09:00:00+00:00'::TIMESTAMPTZ,
            'system', 'match.restore', 'app', 'match_decisions',
            'decision-missing-debit', 'op-decision-missing-debit'
        )
        """
    )

    missing_debit = next(
        row
        for row in module.load_conversion_rows(t.cast(t.Any, _DatabaseContext(db)))
        if row.transfer_pair_id == "decision-missing-debit"
    )
    assert (
        missing_debit.from_transaction_id,
        missing_debit.from_account_id,
        missing_debit.from_date,
        missing_debit.from_amount,
        missing_debit.from_currency,
    ) == (
        "txn-missing-out",
        "acct-eur",
        date(2026, 3, 18),
        Decimal("20.00"),
        "EUR",
    )
    assert (
        missing_debit.to_transaction_id,
        missing_debit.to_account_id,
        missing_debit.to_date,
        missing_debit.to_amount,
        missing_debit.to_currency,
    ) == (None, None, None, None, None)
    assert missing_debit.coverage_reason == "missing_leg"
    assert str(missing_debit.updated_at) == "2026-03-23 09:00:00+00:00"

    missing_credit = next(
        row
        for row in module.load_conversion_rows(t.cast(t.Any, _DatabaseContext(db)))
        if row.transfer_pair_id == "decision-missing-credit"
    )
    assert (
        missing_credit.from_transaction_id,
        missing_credit.from_account_id,
        missing_credit.from_date,
        missing_credit.from_amount,
        missing_credit.from_currency,
    ) == (None, None, None, None, None)
    assert (
        missing_credit.to_transaction_id,
        missing_credit.to_account_id,
        missing_credit.to_date,
        missing_credit.to_amount,
        missing_credit.to_currency,
    ) == (
        "txn-missing-in",
        "acct-gbp",
        date(2026, 3, 18),
        Decimal("30.00"),
        "GBP",
    )
    assert missing_credit.coverage_reason == "missing_leg"

    debit_accounting = module.derive_currency_accounting((missing_debit,), (), {})
    assert len(debit_accounting.gains) == 1
    assert debit_accounting.gains[0].disposed_amount == Decimal("20.00")
    assert debit_accounting.gains[0].coverage_reason == "missing_leg"
    credit_accounting = module.derive_currency_accounting((missing_credit,), (), {})
    assert len(credit_accounting.lots) == 1
    assert credit_accounting.lots[0].remaining_quantity == Decimal("30.00")
    assert credit_accounting.lots[0].coverage_reason == "missing_leg"

    db.execute(
        """
        UPDATE prep.int_transactions__merged
           SET conversion_from_date = transaction_date,
               conversion_from_amount = amount,
               conversion_from_currency = 'EUR',
               to_amount = 25.00,
               to_currency = 'USD',
               conversion_source_type = 'manual',
               conversion_source_origin = 'user',
               conversion_source_transaction_id = 'native-missing-out'
         WHERE transaction_id = 'txn-missing-out'
        """
    )
    overlapping_partial = [
        row
        for row in module.load_conversion_rows(t.cast(t.Any, _DatabaseContext(db)))
        if row.from_transaction_id == "txn-missing-out"
    ]
    assert len(overlapping_partial) == 1
    assert overlapping_partial[0].source_shape == "linked_two_row"

    db.execute(
        """
        UPDATE prep.int_transactions__merged
           SET conversion_from_date = transaction_date,
               conversion_from_amount = amount,
               conversion_from_currency = 'USD',
               to_amount = 95.00,
               to_currency = 'EUR',
               conversion_source_type = 'manual',
               conversion_source_origin = 'user',
               conversion_source_transaction_id = 'native-linked-out'
         WHERE transaction_id = 'txn-linked-out'
        """
    )

    overlapping = [
        row
        for row in module.load_conversion_rows(t.cast(t.Any, _DatabaseContext(db)))
        if row.from_transaction_id == "txn-linked-out"
    ]
    assert len(overlapping) == 1
    assert overlapping[0].source_shape == "linked_two_row"

    db.execute(
        """
        INSERT INTO prep.int_transactions__merged VALUES
            ('txn-a-collision', 'acct-eur', '2026-03-24'::DATE, -40.00,
             'EUR', '2026-03-24'::DATE, -40.00, 'EUR', 50.00, 'USD',
             'plaid', 'item-correct', 'native-collision-out',
             '2026-03-24 09:00:00+00:00'::TIMESTAMPTZ),
            ('txn-z-collision', 'acct-eur', '2026-03-25'::DATE, -99.00,
             'GBP', '2026-03-25'::DATE, -99.00, 'GBP', 120.00, 'USD',
             'plaid', 'item-other', 'native-collision-out',
             '2026-03-25 09:00:00+00:00'::TIMESTAMPTZ)
        """
    )
    db.execute(
        """
        INSERT INTO prep.int_transactions__matched VALUES
            ('txn-a-collision', 'native-collision-out', 'plaid', 'item-correct',
             'acct-eur'),
            ('txn-z-collision', 'native-collision-out', 'plaid', 'item-other',
             'acct-eur')
        """
    )
    db.execute(
        """
        INSERT INTO core.fct_transactions VALUES
            ('txn-a-collision', 'EUR', '2026-03-24 09:00:00+00:00'::TIMESTAMPTZ),
            ('txn-z-collision', 'GBP', '2026-03-25 09:00:00+00:00'::TIMESTAMPTZ)
        """
    )
    db.execute(
        """
        INSERT INTO app.match_decisions (
            match_id, source_transaction_id_a, source_type_a, source_origin_a,
            source_transaction_id_b, source_type_b, source_origin_b,
            account_id, account_id_b, match_type, match_status, decided_by,
            decided_at
        ) VALUES (
            'decision-origin-missing', 'native-collision-out', 'plaid',
            'item-correct', 'native-absent-origin-credit', 'plaid', 'item-credit',
            'acct-eur', 'acct-absent', 'transfer', 'accepted', 'user',
            '2026-03-24 10:00:00+00:00'::TIMESTAMPTZ
        )
        """
    )

    collision_rows = [
        row
        for row in module.load_conversion_rows(t.cast(t.Any, _DatabaseContext(db)))
        if row.from_source_transaction_id == "native-collision-out"
    ]
    assert {
        (row.source_shape, row.from_transaction_id, row.from_source_origin)
        for row in collision_rows
    } == {
        ("linked_two_row", "txn-a-collision", "item-correct"),
        ("single_row", "txn-z-collision", "item-other"),
    }


def test_home_undo_to_unset_uses_home_audit_freshness() -> None:
    module = importlib.import_module("moneybin.currency_lots.sqlmesh_loader")
    context = _ProfileFreshnessContext(
        pd.DataFrame(columns=t.cast(t.Any, ["home_currency", "profile_updated_at"])),
        _profile_watermarks({
            "target_id": "profile",
            "mutation_updated_at": "2026-03-22 09:00:00+00:00",
        }),
        _profile_audits({
            "occurred_at": "2026-03-22 09:00:00+00:00",
            "before_value": '{"home_currency":"USD"}',
            "after_value": '{"home_currency":null}',
        }),
    )

    home_currency, updated_at = module._load_home_currency(  # pyright: ignore[reportPrivateUsage]
        t.cast(t.Any, context)
    )

    assert home_currency is None
    assert updated_at == datetime(2026, 3, 22, 9, tzinfo=UTC)


def test_display_target_write_and_undo_keep_home_and_lot_freshness() -> None:
    """Report-target events do not become FX-accounting input changes."""
    profile_audits = _profile_audits(
        {
            "occurred_at": "2026-03-10 09:00:00+00:00",
            "before_value": '{"home_currency":"EUR"}',
            "after_value": '{"home_currency":"USD"}',
        },
        {
            "occurred_at": "2026-03-20 09:00:00+00:00",
            "before_value": '{"home_currency":"USD"}',
            "after_value": '{"home_currency":"USD"}',
        },
        {
            "occurred_at": "2026-03-21 09:00:00+00:00",
            "before_value": '{"home_currency":"USD"}',
            "after_value": '{"home_currency":"USD"}',
        },
    )
    module = importlib.import_module("moneybin.currency_lots.sqlmesh_loader")
    home_currency, home_updated_at = module._load_home_currency(  # pyright: ignore[reportPrivateUsage]
        t.cast(
            t.Any,
            _ProfileFreshnessContext(
                _profile("USD", "2026-03-21 09:00:00+00:00"),
                _profile_watermarks({
                    "target_id": "profile",
                    "mutation_updated_at": "2026-03-21 09:00:00+00:00",
                }),
                profile_audits,
            ),
        )
    )

    assert (home_currency, home_updated_at) == (
        "USD",
        datetime(2026, 3, 10, 9, tzinfo=UTC),
    )

    rows = _load(
        _context(
            single=_frame(
                _single(
                    from_currency="USD",
                    to_currency="EUR",
                    from_amount="-100.00",
                    to_amount="80.00",
                    candidate_updated_at="2026-03-01 09:00:00+00:00",
                )
            ),
            profile_updated_at="2026-03-20 09:00:00+00:00",
            profile_audits=profile_audits,
        )
    )

    assert rows[0].updated_at == datetime(2026, 3, 10, 9, tzinfo=UTC)
    accounting = importlib.import_module(
        "moneybin.currency_lots.sqlmesh_loader"
    ).derive_currency_accounting(rows, (), {})
    assert accounting.lots[0].updated_at == datetime(2026, 3, 10, 9, tzinfo=UTC)


def test_legacy_home_freshness_survives_target_write_and_undo() -> None:
    """The first target event retains a pre-audit profile's home watermark."""
    module = importlib.import_module("moneybin.currency_lots.sqlmesh_loader")
    legacy_updated_at = "2026-03-01 09:00:00+00:00"

    no_audit_home, no_audit_updated_at = module._load_home_currency(  # pyright: ignore[reportPrivateUsage]
        t.cast(
            t.Any,
            _ProfileFreshnessContext(
                _profile("USD", legacy_updated_at),
                _profile_watermarks(),
                _profile_audits(),
            ),
        )
    )
    target_home, target_updated_at = module._load_home_currency(  # pyright: ignore[reportPrivateUsage]
        t.cast(
            t.Any,
            _ProfileFreshnessContext(
                _profile("USD", "2026-03-20 09:00:00+00:00"),
                _profile_watermarks({
                    "target_id": "profile",
                    "mutation_updated_at": "2026-03-21 09:00:00+00:00",
                }),
                _profile_audits(
                    {
                        "occurred_at": "2026-03-20 09:00:00+00:00",
                        "before_value": (
                            '{"home_currency":"USD","updated_at":"2026-03-01 09:00:00+00:00"}'
                        ),
                        "after_value": (
                            '{"home_currency":"USD","updated_at":"2026-03-20 09:00:00+00:00"}'
                        ),
                    },
                    {
                        "occurred_at": "2026-03-21 09:00:00+00:00",
                        "before_value": (
                            '{"home_currency":"USD","updated_at":"2026-03-20 09:00:00+00:00"}'
                        ),
                        "after_value": (
                            '{"home_currency":"USD","updated_at":"2026-03-21 09:00:00+00:00"}'
                        ),
                    },
                ),
            ),
        )
    )

    assert (no_audit_home, no_audit_updated_at) == (
        "USD",
        datetime(2026, 3, 1, 9, tzinfo=UTC),
    )
    assert (target_home, target_updated_at) == (
        "USD",
        datetime(2026, 3, 1, 9, tzinfo=UTC),
    )


@pytest.mark.parametrize(
    ("from_amount", "from_currency", "to_amount", "to_currency", "rate"),
    [
        ("-100.00", "USD", "90.00", "EUR", Decimal("0.90000000")),
        ("-90.00", "EUR", "100.00", "USD", Decimal("1.11111111")),
    ],
)
def test_accepted_two_row_conversion_preserves_orientation_and_actual_terms(
    from_amount: str,
    from_currency: str,
    to_amount: str,
    to_currency: str,
    rate: Decimal,
) -> None:
    rows = _load(
        _context(
            linked=_frame(
                _linked(
                    from_amount=from_amount,
                    from_currency=from_currency,
                    to_amount=to_amount,
                    to_currency=to_currency,
                )
            )
        )
    )

    assert len(rows) == 1
    row = rows[0]
    assert (row.from_currency, row.to_currency) == (from_currency, to_currency)
    assert row.from_amount == abs(Decimal(from_amount))
    assert row.to_amount == abs(Decimal(to_amount))
    assert row.executed_rate == rate
    assert row.home_value == Decimal("100.00")
    assert row.valuation_source_type == "actual"
    assert row.coverage_status == "complete"


def test_home_to_foreign_actual_valuation_uses_sent_leg_date() -> None:
    """Actual Home value is dated by the Home leg that supplies it."""
    row = _load(
        _context(linked=_frame(_linked(from_date="2026-03-15", to_date="2026-03-16")))
    )[0]

    assert row.valuation_source_type == "actual"
    assert row.valuation_rate_date == date(2026, 3, 15)


def test_source_provided_single_row_keeps_one_evidence_identity() -> None:
    row = _load(_context(single=_frame(_single())))[0]

    assert row.source_shape == "single_row"
    assert row.transfer_pair_id is None
    assert row.from_transaction_id == "txn-single"
    assert row.to_transaction_id is None
    assert row.to_account_id == "acct-eur"
    assert row.from_source_transaction_id == "native-single"
    assert row.to_source_transaction_id == "native-single"


def test_conversion_id_ignores_corrected_amounts_and_dates() -> None:
    original = _load(_context(linked=_frame(_linked())))[0]
    corrected = _load(
        _context(
            linked=_frame(
                _linked(
                    from_date="2026-03-17",
                    to_date="2026-03-17",
                    from_amount="-110.00",
                    to_amount="99.00",
                )
            )
        )
    )[0]

    assert original.conversion_id == corrected.conversion_id


def test_linked_conversion_id_uses_transfer_evidence_identity() -> None:
    row = _load(_context(linked=_frame(_linked())))[0]

    assert row.conversion_id == "fxc_18b6a46c9f164284"


def test_single_row_conversion_id_uses_transaction_evidence_identity() -> None:
    row = _load(_context(single=_frame(_single())))[0]

    assert row.conversion_id == "fxc_2bbdacbd8d0310a6"


def test_only_accepted_unreversed_transfer_decisions_are_queried() -> None:
    context = _context()

    assert _load(context) == []
    decision_queries = "\n".join(context.queries[:2]).lower()
    assert "match_status = 'accepted'" in decision_queries
    assert "reversed_at is null" in decision_queries
    assert "match_type = 'transfer'" in decision_queries
    assert "match_proposals" not in "\n".join(context.queries).lower()


def test_same_currency_transfer_is_not_a_currency_conversion() -> None:
    assert (
        _load(_context(linked=_frame(_linked(from_currency="USD", to_currency="USD"))))
        == []
    )


def test_positive_sent_amount_is_incomplete_shape() -> None:
    row = _load(_context(linked=_frame(_linked(from_amount="100.00"))))[0]

    assert row.coverage_status == "incomplete"
    assert row.coverage_reason == "incomplete_shape"
    assert row.from_amount is None
    assert row.to_amount == Decimal("90.00")
    assert row.executed_rate is None


@pytest.mark.parametrize("to_amount", ["0.00", "-90.00"])
def test_nonpositive_received_amount_is_incomplete_shape(to_amount: str) -> None:
    row = _load(_context(linked=_frame(_linked(to_amount=to_amount))))[0]

    assert row.coverage_status == "incomplete"
    assert row.coverage_reason == "incomplete_shape"
    assert row.from_amount == Decimal("100.00")
    assert row.to_amount is None
    assert row.executed_rate is None


def test_reversed_transfer_terms_are_incomplete_shape() -> None:
    row = _load(
        _context(linked=_frame(_linked(from_amount="100.00", to_amount="-90.00")))
    )[0]

    assert row.coverage_status == "incomplete"
    assert row.coverage_reason == "incomplete_shape"
    assert row.from_amount is None
    assert row.to_amount is None
    assert row.executed_rate is None


def test_invalid_same_currency_transfer_stays_inspectable() -> None:
    rows = _load(
        _context(
            linked=_frame(
                _linked(
                    from_amount="100.00",
                    from_currency="USD",
                    to_currency="USD",
                )
            )
        )
    )

    assert len(rows) == 1
    assert rows[0].coverage_status == "incomplete"
    assert rows[0].coverage_reason == "incomplete_shape"


def test_accepted_decision_missing_from_transfer_bridge_stays_inspectable() -> None:
    row = _load(_context(missing=_frame(_missing())))[0]

    assert row.transfer_pair_id == "decision-1"
    assert row.coverage_status == "incomplete"
    assert row.coverage_reason == "missing_leg"
    assert row.executed_rate is None


def test_single_row_without_received_amount_is_incomplete_shape() -> None:
    rows = _load(
        _context(
            single=_frame(
                _single(
                    from_transaction_id="txn-acquire",
                    from_date="2026-03-15",
                    to_date="2026-03-15",
                    from_amount="-100.00",
                    from_currency="USD",
                    to_amount="80.00",
                    to_currency="EUR",
                    from_source_transaction_id="native-acquire",
                    to_source_transaction_id="native-acquire",
                    candidate_updated_at="2026-03-15 14:00:00+00:00",
                ),
                _single(
                    from_transaction_id="txn-dispose",
                    from_amount="-20.00",
                    from_currency="EUR",
                    to_amount=None,
                    to_currency="USD",
                    from_source_transaction_id="native-dispose",
                    to_source_transaction_id="native-dispose",
                ),
            )
        )
    )

    row = next(row for row in rows if row.from_transaction_id == "txn-dispose")

    assert row.coverage_status == "incomplete"
    assert row.coverage_reason == "incomplete_shape"

    module = importlib.import_module("moneybin.currency_lots.sqlmesh_loader")
    result = module.derive_currency_accounting(rows, (), {})

    assert len(result.lots) == 1
    assert result.lots[0].remaining_quantity == Decimal("60.00")
    assert len(result.gains) == 1
    assert result.gains[0].disposed_amount == Decimal("20.00")
    assert result.gains[0].proceeds is None
    assert result.gains[0].cost_basis is None
    assert result.gains[0].gain_loss is None
    assert result.gains[0].coverage_reason == "incomplete_shape"


@pytest.mark.parametrize("unknown_currency", [None, "EURO"])
def test_single_row_unknown_received_currency_preserves_known_disposal(
    unknown_currency: str | None,
) -> None:
    rows = _load(
        _context(
            single=_frame(
                _single(
                    from_transaction_id="txn-acquire",
                    from_date="2026-03-15",
                    to_date="2026-03-15",
                    from_amount="-100.00",
                    from_currency="USD",
                    to_amount="80.00",
                    to_currency="EUR",
                    from_source_transaction_id="native-acquire",
                    to_source_transaction_id="native-acquire",
                    candidate_updated_at="2026-03-15 14:00:00+00:00",
                ),
                _single(
                    from_transaction_id="txn-dispose",
                    from_amount="-20.00",
                    from_currency="EUR",
                    to_amount="30.00",
                    to_currency=unknown_currency,
                    from_source_transaction_id="native-dispose",
                    to_source_transaction_id="native-dispose",
                ),
            )
        )
    )

    disposal = next(row for row in rows if row.from_transaction_id == "txn-dispose")
    assert disposal.coverage_reason == "unknown_currency"

    module = importlib.import_module("moneybin.currency_lots.sqlmesh_loader")
    result = module.derive_currency_accounting(rows, (), {})

    assert len(result.lots) == 1
    assert result.lots[0].remaining_quantity == Decimal("60.00")
    assert len(result.gains) == 1
    assert result.gains[0].disposed_amount == Decimal("20.00")
    assert result.gains[0].proceeds is None
    assert result.gains[0].cost_basis is None
    assert result.gains[0].gain_loss is None
    assert result.gains[0].coverage_reason == "unknown_currency"


def test_unknown_currency_precedes_missing_home_currency() -> None:
    row = _load(
        _context(
            linked=_frame(_linked(to_currency=None)),
            home_currency=None,
        )
    )[0]

    assert row.coverage_reason == "unknown_currency"


def test_missing_home_currency_is_visible() -> None:
    row = _load(_context(linked=_frame(_linked()), home_currency=None))[0]

    assert row.coverage_reason == "missing_home_currency"


def test_exact_date_override_outranks_provider_cache() -> None:
    override = {
        "from_currency": "GBP",
        "to_currency": "USD",
        "rate_date": "2026-03-16",
        "rate": "1.25000000",
        "rate_updated_at": "2026-03-16 16:00:00+00:00",
    }
    provider = {
        "from_currency": "GBP",
        "to_currency": "USD",
        "rate_date": "2026-03-16",
        "rate": "1.20000000",
        "source_type": "frankfurter",
        "loaded_at": "2026-03-16 15:00:00+00:00",
    }

    row = _load(
        _context(
            single=_frame(
                _single(
                    from_currency="EUR",
                    to_currency="GBP",
                    to_amount="100.00",
                )
            ),
            overrides=_overrides(override),
            provider_rates=_provider_rates(provider),
        )
    )[0]

    assert row.home_value == Decimal("125.00")
    assert row.valuation_rate == Decimal("1.25000000")
    assert row.valuation_rate_date == date(2026, 3, 16)
    assert row.valuation_source_type == "override"


def test_weekend_uses_only_the_certain_friday_cache_row() -> None:
    friday_rate = {
        "from_currency": "GBP",
        "to_currency": "USD",
        "rate_date": "2026-03-13",
        "rate": "1.20000000",
        "source_type": "frankfurter",
        "loaded_at": "2026-03-13 15:00:00+00:00",
    }
    row = _load(
        _context(
            single=_frame(
                _single(
                    from_date="2026-03-15",
                    to_date="2026-03-15",
                    from_currency="EUR",
                    to_currency="GBP",
                    to_amount="100.00",
                )
            ),
            provider_rates=_provider_rates(friday_rate),
        )
    )[0]

    assert row.home_value == Decimal("120.00")
    assert row.valuation_rate_date == date(2026, 3, 13)
    assert row.valuation_source_type == "frankfurter"


def test_missing_weekday_rate_never_substitutes_an_earlier_day() -> None:
    monday_rate = {
        "from_currency": "GBP",
        "to_currency": "USD",
        "rate_date": "2026-03-16",
        "rate": "1.20000000",
        "source_type": "frankfurter",
        "loaded_at": "2026-03-16 15:00:00+00:00",
    }
    row = _load(
        _context(
            single=_frame(
                _single(
                    from_date="2026-03-17",
                    to_date="2026-03-17",
                    from_currency="EUR",
                    to_currency="GBP",
                )
            ),
            provider_rates=_provider_rates(monday_rate),
        )
    )[0]

    assert row.coverage_reason == "missing_valuation_rate"
    assert row.home_value is None
    assert row.valuation_rate is None


def test_foreign_to_foreign_uses_received_currency_rate_and_its_provenance() -> None:
    received_rate = {
        "from_currency": "GBP",
        "to_currency": "USD",
        "rate_date": "2026-03-16",
        "rate": "1.234567895",
        "source_type": "provider-b",
        "loaded_at": "2026-03-16 15:00:00+00:00",
    }
    wrong_sent_rate = {
        "from_currency": "EUR",
        "to_currency": "USD",
        "rate_date": "2026-03-16",
        "rate": "9.00000000",
        "source_type": "provider-a",
        "loaded_at": "2026-03-16 15:00:00+00:00",
    }
    row = _load(
        _context(
            single=_frame(
                _single(
                    from_currency="EUR",
                    to_currency="GBP",
                    to_amount="100.00",
                )
            ),
            provider_rates=_provider_rates(received_rate, wrong_sent_rate),
        )
    )[0]

    assert row.home_value == Decimal("123.46")
    assert row.valuation_rate == Decimal("1.23456790")
    assert row.valuation_source_type == "provider-b"


def test_newest_provider_row_then_source_type_is_deterministic() -> None:
    rows = [
        {
            "from_currency": "GBP",
            "to_currency": "USD",
            "rate_date": "2026-03-16",
            "rate": "1.10000000",
            "source_type": "old-provider",
            "loaded_at": "2026-03-16 14:00:00+00:00",
        },
        {
            "from_currency": "GBP",
            "to_currency": "USD",
            "rate_date": "2026-03-16",
            "rate": "1.30000000",
            "source_type": "z-provider",
            "loaded_at": "2026-03-16 15:00:00+00:00",
        },
        {
            "from_currency": "GBP",
            "to_currency": "USD",
            "rate_date": "2026-03-16",
            "rate": "1.20000000",
            "source_type": "a-provider",
            "loaded_at": "2026-03-16 15:00:00+00:00",
        },
    ]
    row = _load(
        _context(
            single=_frame(
                _single(from_currency="EUR", to_currency="GBP", to_amount="10.00")
            ),
            provider_rates=_provider_rates(*rows),
        )
    )[0]

    assert row.home_value == Decimal("12.00")
    assert row.valuation_source_type == "a-provider"


def test_amount_and_date_proximity_without_accepted_evidence_produces_no_row() -> None:
    assert _load(_context()) == []


@pytest.mark.parametrize("reverse", [False, True])
def test_provider_rate_ranking_accepts_null_and_aware_timestamps(reverse: bool) -> None:
    rows = [
        {
            "from_currency": "GBP",
            "to_currency": "USD",
            "rate_date": "2026-03-16",
            "rate": rate,
            "source_type": source,
            "loaded_at": stamp,
        }
        for rate, source, stamp in [
            ("1.10000000", "null-provider", None),
            ("1.30000000", "z-provider", "2026-03-16T15:00:00+00:00"),
            ("1.20000000", "a-provider", "2026-03-16T11:00:00-04:00"),
        ]
    ]
    row = _load(
        _context(
            single=_frame(
                _single(from_currency="EUR", to_currency="GBP", to_amount="10.00")
            ),
            provider_rates=_provider_rates(
                *(list(reversed(rows)) if reverse else rows)
            ),
        )
    )[0]
    assert row.home_value == Decimal("12.00")
    assert row.valuation_source_type == "a-provider"


@pytest.mark.parametrize("value", [datetime(2025, 7, 1, 1, 30), "2025-07-01T01:30:00"])
def test_warehouse_timestamp_parser_refuses_naive_values(value: object) -> None:
    module = importlib.import_module("moneybin.currency_lots.sqlmesh_loader")
    with pytest.raises(ValueError, match="offset"):
        module._opt_timestamp(value)  # pyright: ignore[reportPrivateUsage]  # strict warehouse boundary


def test_warehouse_timestamp_parser_normalizes_offsets_and_null() -> None:
    module = importlib.import_module("moneybin.currency_lots.sqlmesh_loader")
    parsed = module._opt_timestamp("2025-07-01T01:30:00.123456-04:00")  # pyright: ignore[reportPrivateUsage]
    assert parsed == datetime(2025, 7, 1, 5, 30, 0, 123456, tzinfo=UTC)
    assert parsed.tzinfo is UTC
    assert module._opt_timestamp(None) is None  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize(
    "provenance", ["supported", "scoped", "wrong_side", "missing", "ambiguous"]
)
def test_fx_home_freshness_decodes_preserved_legacy_audit_with_provenance(
    db: Database, provenance: str
) -> None:
    from pydantic import TypeAdapter

    from moneybin.temporal_contract import LegacyTimeRule

    original = '{ "home_currency": "USD", "updated_at": "2025-07-01 01:30:00.123456" }'
    db.execute("UPDATE app.profile_settings SET home_currency = 'USD'")
    db.execute(
        "INSERT INTO app.audit_log (audit_id, occurred_at, actor, action, target_schema, "
        "target_table, target_id, before_value, after_value, operation_id) VALUES "
        "('synthetic-home', TIMESTAMPTZ '2025-10-01 00:00:00+00', 'test', "
        "'profile.display_currency_targets', 'app', 'profile_settings', 'profile', ?, ?, 'synthetic-op')",
        [original, '{"home_currency":"USD"}'],
    )
    rules = tuple(
        LegacyTimeRule(
            schema="app",
            table="profile_settings",
            column="updated_at",
            writer_era="local-naive",
            zone=zone,
            recorded_from=datetime(2025, 1, 1, tzinfo=UTC),
            recorded_until=datetime(2026, 1, 1, tzinfo=UTC),
            audit_id="synthetic-home"
            if provenance in {"scoped", "wrong_side"}
            else None,
            image_side=("after" if provenance == "wrong_side" else "before")
            if provenance in {"scoped", "wrong_side"}
            else None,
        )
        for zone in (
            ["America/New_York"]
            if provenance in {"supported", "scoped", "wrong_side"}
            else ["America/New_York", "Asia/Tokyo"]
        )
    )
    if provenance == "missing":
        db.execute("DELETE FROM app.utc_upgrade_provenance")
    else:
        db.execute(
            "UPDATE app.utc_upgrade_provenance SET rules = ? WHERE contract_version = 2",
            [TypeAdapter(tuple[LegacyTimeRule, ...]).dump_json(rules).decode()],
        )
    module = importlib.import_module("moneybin.currency_lots.sqlmesh_loader")
    if provenance in {"supported", "scoped"}:
        assert module._load_home_currency(t.cast(t.Any, _DatabaseContext(db))) == (
            "USD",
            datetime(2025, 7, 1, 5, 30, 0, 123456, tzinfo=UTC),
        )  # pyright: ignore[reportPrivateUsage]
    else:
        with pytest.raises(ValueError, match="provenance"):
            module._load_home_currency(t.cast(t.Any, _DatabaseContext(db)))  # pyright: ignore[reportPrivateUsage]
    assert db.execute(
        "SELECT before_value::VARCHAR FROM app.audit_log WHERE audit_id = 'synthetic-home'"
    ).fetchone() == (original,)


@pytest.mark.parametrize("path", ["linked", "missing", "same_currency"])
def test_simplefin_classification_advances_explicit_currency_transfer_freshness(
    db: Database, path: str
) -> None:
    """Classifier edits reach derived money even with explicit captured currency."""
    module = importlib.import_module("moneybin.currency_lots.sqlmesh_loader")
    db.execute("""UPDATE app.profile_settings SET home_currency = 'USD',
        updated_at = TIMESTAMPTZ '2026-03-01 09:00:00+00' WHERE scope = 'profile'
    """)
    db.execute("CREATE SCHEMA IF NOT EXISTS prep")
    db.execute("""CREATE OR REPLACE TABLE core.bridge_transfers (
        transfer_id VARCHAR, debit_transaction_id VARCHAR, credit_transaction_id VARCHAR
    )""")
    db.execute("""CREATE OR REPLACE TABLE prep.int_transactions__matched (
        transaction_id VARCHAR, source_transaction_id VARCHAR, source_type VARCHAR,
        source_origin VARCHAR, account_id VARCHAR
    )""")
    db.execute("""CREATE OR REPLACE TABLE prep.int_transactions__merged (
        transaction_id VARCHAR, account_id VARCHAR, transaction_date DATE,
        amount DECIMAL(18, 2), currency_code VARCHAR,
        conversion_from_date DATE, conversion_from_amount DECIMAL(18, 2),
        conversion_from_currency VARCHAR, to_amount DECIMAL(18, 2),
        to_currency VARCHAR, conversion_source_type VARCHAR,
        conversion_source_origin VARCHAR, conversion_source_transaction_id VARCHAR,
        loaded_at TIMESTAMPTZ
    )""")
    db.execute("""CREATE OR REPLACE TABLE core.fct_transactions (
        transaction_id VARCHAR, account_id VARCHAR, transaction_date DATE,
        amount DECIMAL(18, 2), currency_code VARCHAR,
        loaded_at TIMESTAMPTZ, updated_at TIMESTAMPTZ
    )""")
    db.execute("""CREATE OR REPLACE VIEW prep.int_accounts__merged AS
        SELECT account_id, currency_code, account_type_changed_at,
            account_subtype_changed_at,
            GREATEST(TIMESTAMPTZ '2026-03-16 09:00:00+00',
                account_type_changed_at, account_subtype_changed_at) AS updated_at
        FROM app.account_settings
    """)
    debit_currency = "EUR" if path == "same_currency" else "USD"
    credit_amount = Decimal("100.00") if path == "same_currency" else Decimal("90.00")
    db.execute(
        """INSERT INTO app.account_settings
        (account_id, currency_code, updated_at) VALUES
        ('acct-a', ?, TIMESTAMPTZ '2026-03-16 09:00:00+00'),
        ('acct-b', 'EUR', TIMESTAMPTZ '2026-03-16 09:00:00+00')
    """,
        [debit_currency],
    )
    db.execute("""INSERT INTO app.match_decisions (
        match_id, source_transaction_id_a, source_type_a, source_origin_a,
        source_transaction_id_b, source_type_b, source_origin_b,
        account_id, account_id_b, match_type, match_status, decided_by, decided_at
    ) VALUES ('classification-transfer', 'native-a', 'simplefin', 'origin-a',
        'native-b', 'simplefin', 'origin-b', 'acct-a', 'acct-b',
        'transfer', 'accepted', 'user', TIMESTAMPTZ '2026-03-16 09:00:00+00')
    """)
    for transaction_id, account_id, amount, currency in [
        ("txn-a", "acct-a", Decimal("-100.00"), debit_currency),
        ("txn-b", "acct-b", credit_amount, "EUR"),
    ]:
        native = "native-a" if account_id == "acct-a" else "native-b"
        origin = "origin-a" if account_id == "acct-a" else "origin-b"
        db.execute(
            "INSERT INTO prep.int_transactions__matched VALUES (?, ?, 'simplefin', ?, ?)",
            [transaction_id, native, origin, account_id],
        )
        if path == "missing" and account_id == "acct-a":
            continue
        db.execute(
            """INSERT INTO prep.int_transactions__merged
            (transaction_id, account_id, transaction_date, amount, currency_code, loaded_at)
            VALUES (?, ?, DATE '2026-03-16', ?, ?, TIMESTAMPTZ '2026-03-16 09:00:00+00')
        """,
            [transaction_id, account_id, amount, currency],
        )
        db.execute(
            """INSERT INTO core.fct_transactions VALUES
            (?, ?, DATE '2026-03-16', ?, ?, TIMESTAMPTZ '2026-03-16 09:00:00+00',
                TIMESTAMPTZ '2026-04-01 09:00:00+00')
        """,
            [transaction_id, account_id, amount, currency],
        )
    if path != "missing":
        db.execute(
            "INSERT INTO core.bridge_transfers VALUES ('classification-transfer', 'txn-a', 'txn-b')"
        )

    def loaded_stamp() -> datetime | None:
        context = t.cast(t.Any, _DatabaseContext(db))
        if path == "same_currency":
            rows = module._load_same_currency_transfers(
                context, home_currency="USD", home_updated_at=None
            )
        else:
            rows = module.load_conversion_rows(context)
        assert len(rows) == 1
        return rows[0].updated_at

    assert loaded_stamp() == datetime(2026, 3, 16, 9, tzinfo=UTC)
    for column, day in [
        ("account_subtype_changed_at", 20),
        ("account_type_changed_at", 21),
    ]:
        stamp = datetime(2026, 3, day, 9, tzinfo=UTC)
        db.execute(
            f"UPDATE app.account_settings SET {column} = ? WHERE account_id = 'acct-a'",  # noqa: S608  # literal test column names
            [stamp],
        )
        assert loaded_stamp() == stamp
    db.execute("""UPDATE app.account_settings SET official_name = 'Renamed',
        updated_at = TIMESTAMPTZ '2026-04-01 09:00:00+00' WHERE account_id = 'acct-a'
    """)
    assert loaded_stamp() == datetime(2026, 3, 21, 9, tzinfo=UTC)
