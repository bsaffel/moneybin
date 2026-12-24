"""Balance service.

Per-account balance queries, history, reconciliation, and assertion CRUD.
Backs both CLI (moneybin accounts balance ...) and MCP (accounts_balance_*).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import cast

import duckdb

from moneybin.database import Database
from moneybin.privacy.payloads.balances import (
    BalanceAssertionListPayload,
    BalanceAssertionPayload,
    BalanceAssertionRow,
    BalanceObservationListPayload,
    BalanceObservationRow,
)
from moneybin.protocol.envelope import resolve_display_currency
from moneybin.services.account_service import assert_account_exists
from moneybin.services.audit_service import AuditService
from moneybin.tables import (
    BALANCE_ASSERTIONS,
    DIM_ACCOUNTS,
    FCT_BALANCES_DAILY,
    INT_ACCOUNTS_SURVIVORS,
    INT_BALANCE_ASSERTIONS_MERGED,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class BalanceAssertionSnapshot:
    """Exact assertion state used for pre-mutation verification.

    ``superseded_count`` is how many other balances accounts merged into this
    one hold for the same date. A delete removes those too.
    """

    account_id: str
    assertion_date: date
    balance: Decimal
    notes: str | None
    created_at: str
    updated_at: str
    superseded_count: int = 0


def balances_display_currency(payload: BalanceObservationListPayload) -> str | None:
    """The single currency these observations share, else ``None``.

    Balance rows carry their own currency and one account's can change between
    observations, so the envelope may not fall back to ``build_envelope``'s
    "USD" default — that would label a EUR account's money in dollars
    (multi-currency.md Requirement 5). Shared by the MCP tools and the CLI
    commands so both answer ``display_currency`` identically.
    """
    return resolve_display_currency(row.currency_code for row in payload.observations)


def _observation_row_from_db(row: tuple[object, ...]) -> BalanceObservationRow:
    """Construct a BalanceObservationRow from a SELECT result tuple.

    Columns: account_id, balance_date, balance, is_observed, observation_source,
    reconciliation_delta, currency_code.
    """
    return BalanceObservationRow(
        account_id=row[0],  # type: ignore[arg-type]
        balance_date=row[1],  # type: ignore[arg-type]
        balance=row[2],  # type: ignore[arg-type]
        is_observed=row[3],  # type: ignore[arg-type]
        observation_source=row[4],  # type: ignore[arg-type]
        reconciliation_delta=row[5],  # type: ignore[arg-type]
        currency_code=row[6],  # type: ignore[arg-type]
    )


def _assertion_row_from_db(row: tuple[object, ...]) -> BalanceAssertionRow:
    """Construct a BalanceAssertionRow from a SELECT result tuple.

    Columns: account_id, assertion_date, balance, notes, created_at,
    currency_code.
    """
    return BalanceAssertionRow(
        account_id=row[0],  # type: ignore[arg-type]
        assertion_date=row[1],  # type: ignore[arg-type]
        balance=row[2],  # type: ignore[arg-type]
        notes=row[3],  # type: ignore[arg-type]
        created_at=str(row[4]),
        currency_code=row[5],  # type: ignore[arg-type]
    )


def _assertion_sql(source: str, tail: str, *, with_currency: bool) -> str:
    """The assertion SELECT, with the ``dim_accounts`` currency join optional.

    ``source`` is a ``TableRef`` name and ``tail`` literal WHERE/ORDER text
    carrying ``?`` placeholders; every value stays parameterized at the call site.
    """
    join = (
        f"LEFT JOIN {DIM_ACCOUNTS.full_name} d USING (account_id)"
        if with_currency
        else ""
    )
    return f"""
        SELECT a.account_id, a.assertion_date, a.balance, a.notes, a.created_at,
               {"d.currency_code" if with_currency else "NULL"}
        FROM {source} a
        {join}
        {tail}
    """  # tail is literal SQL; values bound via the params list


def _assertion_snapshot_from_db(
    row: tuple[object, ...],
) -> BalanceAssertionSnapshot:
    """Construct the exact persisted snapshot from a SELECT result tuple."""
    return BalanceAssertionSnapshot(
        account_id=row[0],  # type: ignore[arg-type]
        assertion_date=row[1],  # type: ignore[arg-type]
        balance=row[2],  # type: ignore[arg-type]
        notes=row[3],  # type: ignore[arg-type]
        created_at=str(row[4]),
        updated_at=str(row[5]),
        superseded_count=row[6],  # type: ignore[arg-type]
    )


class BalanceService:
    """Balance queries, history, reconciliation, and assertion CRUD."""

    def __init__(self, db: Database, *, audit: AuditService | None = None) -> None:
        """Initialize with an open Database connection.

        Composes :class:`BalanceAssertionsRepo` for audited
        ``app.balance_assertions`` writes (Invariant 10), sharing this service's
        ``AuditService``.
        """
        # Deferred to break a circular import — see the matching note in
        # account_service.__init__. `services/__init__` eagerly re-exports this
        # module, so a repo-first import order (e.g. a repo test) would hit a
        # partially-initialized module on a module-level repo import here.
        from moneybin.repositories.balance_assertions_repo import (
            BalanceAssertionsRepo,
        )

        self._db = db
        self._audit = audit if audit is not None else AuditService(db)
        self._assertions_repo = BalanceAssertionsRepo(db, audit=self._audit)

    def _assert_account_exists(self, account_id: str) -> None:
        """Raise UserError if account_id is not in core.dim_accounts."""
        assert_account_exists(self._db, account_id)

    # --- Assertion CRUD ---

    def prepare_assertion_balance(self, balance: Decimal) -> Decimal:
        """Use the assertion column's coercion for previews and equality checks."""
        row = cast(
            tuple[Decimal],
            self._db.execute(
                """SELECT CAST(? AS DECIMAL(18, 2))""", [balance]
            ).fetchone(),
        )
        return row[0]

    def assert_balance(
        self,
        account_id: str,
        assertion_date: date,
        balance: Decimal,
        notes: str | None = None,
        *,
        actor: str,
        verify: Callable[[BalanceAssertionSnapshot | None], None] | None = None,
    ) -> BalanceAssertionPayload:
        """Insert or update a balance assertion (audited via ``BalanceAssertionsRepo``).

        On the INSERT path, created_at and updated_at are both populated from
        the column DEFAULT. On the UPDATE path, created_at is preserved (it
        records first entry) and updated_at is refreshed so `core.fct_balances`
        per-row freshness reflects the edit, per the core-updated-at-convention
        spec.

        ``verify`` checks the exact prior row inside the audited write transaction.
        """
        self._assert_account_exists(account_id)
        self._db.begin()
        try:
            if verify is not None:
                verify(self._find_assertion_snapshot(account_id, assertion_date))
            self._assertions_repo.set(
                account_id,
                assertion_date,
                balance=balance,
                notes=notes,
                actor=actor,
                in_outer_txn=True,
            )
            self._db.commit()
        except BaseException:
            self._db.rollback()
            raise
        # No account id: it can be a typed or legacy bank account number.
        logger.info(f"Asserted balance on {assertion_date}")
        self._restate()
        return BalanceAssertionPayload(
            assertion=self._load_assertion(account_id, assertion_date)
        )

    def delete_assertion(
        self,
        account_id: str,
        assertion_date: date,
        *,
        actor: str,
        verify: Callable[[BalanceAssertionSnapshot], None] | None = None,
    ) -> bool:
        """Delete the assertion for (account_id, assertion_date).

        Balances that merged-in accounts hold for the same date go with it, or one
        of them would take its place. One undo restores them all.

        A date with no assertion is a silent no-op. ``account_id`` is not checked
        against ``dim_accounts`` here: callers resolve what the user typed first.

        When ``verify`` is supplied, it receives the live assertion after the
        transaction begins and immediately before the repository delete. A
        raised exception rolls back without a mutation or audit row.
        """
        self._db.begin()
        try:
            assertion = self._find_assertion_snapshot(account_id, assertion_date)
            if assertion is not None and verify is not None:
                verify(assertion)
            stored_ids = self._stored_account_ids(account_id, assertion_date)
            for stored_id in stored_ids:
                self._assertions_repo.delete(
                    stored_id, assertion_date, actor=actor, in_outer_txn=True
                )
            self._db.commit()
        except BaseException:
            self._db.rollback()
            raise

        if not stored_ids:
            logger.info(f"No balance assertion to delete on {assertion_date}")
            return False
        else:
            logger.info(f"Deleted balance assertion on {assertion_date}")
            self._restate()
            return True

    def _restate(self) -> None:
        """Rebuild the daily balances, which anchor on assertions."""
        from moneybin.services.restate import restate_after_write

        restate_after_write(
            self._db, [BALANCE_ASSERTIONS], committed_change="balance assertion"
        )

    def _follows_merges(self) -> bool:
        """Whether the views that carry balances through merges are built.

        They are SQLMesh outputs, so a profile that has never run ``transform``
        lacks them. It has no merged accounts either.
        """
        row = self._db.execute(
            """
            SELECT COUNT(*) FROM information_schema.tables
            WHERE table_schema = ? AND table_name IN (?, ?)
            """,
            [
                INT_ACCOUNTS_SURVIVORS.schema,
                INT_ACCOUNTS_SURVIVORS.name,
                INT_BALANCE_ASSERTIONS_MERGED.name,
            ],
        ).fetchone()
        return row is not None and row[0] == 2

    def _assertions_source(self) -> str:
        """Assertions under the surviving account, else as stored."""
        return (
            INT_BALANCE_ASSERTIONS_MERGED.full_name
            if self._follows_merges()
            else BALANCE_ASSERTIONS.full_name
        )

    def _stored_account_ids(self, account_id: str, assertion_date: date) -> list[str]:
        """Accounts whose stored assertion counts for this account and date."""
        if not self._follows_merges():
            sql = f"""
                SELECT account_id FROM {BALANCE_ASSERTIONS.full_name}
                WHERE account_id = ? AND assertion_date = ?
            """  # TableRef constant, values parameterized
        else:
            sql = f"""
                SELECT ba.account_id
                FROM {BALANCE_ASSERTIONS.full_name} AS ba
                LEFT JOIN {INT_ACCOUNTS_SURVIVORS.full_name} AS s
                  ON s.absorbed_id = ba.account_id
                WHERE COALESCE(s.account_id, ba.account_id) = ?
                  AND ba.assertion_date = ?
                ORDER BY ba.account_id
            """  # TableRef constants, values parameterized
        rows = self._db.execute(sql, [account_id, assertion_date]).fetchall()
        return [str(row[0]) for row in rows]

    def _fetch_assertions(
        self, tail: str, params: list[object]
    ) -> list[tuple[object, ...]]:
        """Assertion rows for ``tail``, degrading to an unknown currency.

        The currency is joined from ``core.dim_accounts``, which is a SQLMesh
        output rather than a schema-init table: a profile that has never run
        ``transform`` does not have it. Answering without the currency is the
        right degradation — raising would turn every assertion read on a fresh
        profile into an unclassified catalog error the CLI renders as a
        traceback.
        """
        source = self._assertions_source()
        try:
            return self._db.execute(
                _assertion_sql(source, tail, with_currency=True), params
            ).fetchall()
        except duckdb.CatalogException:
            return self._db.execute(
                _assertion_sql(source, tail, with_currency=False), params
            ).fetchall()

    def list_assertions(
        self, account_id: str | None = None
    ) -> BalanceAssertionListPayload:
        """List assertions; optionally filter to a single account."""
        params: list[object] = []
        tail = ""
        if account_id is not None:
            tail = "WHERE a.account_id = ?"
            params.append(account_id)
        tail += " ORDER BY a.account_id, a.assertion_date DESC"
        return BalanceAssertionListPayload(
            assertions=[
                _assertion_row_from_db(row)
                for row in self._fetch_assertions(tail, params)
            ]
        )

    def get_assertion(
        self, account_id: str, assertion_date: date
    ) -> BalanceAssertionRow | None:
        """Return one exact assertion, or ``None`` when absent."""
        return self._find_assertion(account_id, assertion_date)

    def get_assertion_snapshot(
        self, account_id: str, assertion_date: date
    ) -> BalanceAssertionSnapshot | None:
        """Return every persisted field used to verify a mutation target."""
        return self._find_assertion_snapshot(account_id, assertion_date)

    def _load_assertion(
        self, account_id: str, assertion_date: date
    ) -> BalanceAssertionRow:
        assertion = self._find_assertion(account_id, assertion_date)
        if assertion is None:
            # No interpolated account_id: it is ACCOUNT_IDENTIFIER (CRITICAL)
            # and must not reach application logs (no-PII-in-logs rule). This is
            # a should-never-happen invariant guard right after an upsert.
            raise RuntimeError("assertion not found immediately after upsert")
        return assertion

    def _find_assertion(
        self, account_id: str, assertion_date: date
    ) -> BalanceAssertionRow | None:
        """Return one exact assertion, or ``None`` when absent."""
        rows = self._fetch_assertions(
            "WHERE a.account_id = ? AND a.assertion_date = ?",
            [account_id, assertion_date],
        )
        return _assertion_row_from_db(rows[0]) if rows else None

    def _find_assertion_snapshot(
        self, account_id: str, assertion_date: date
    ) -> BalanceAssertionSnapshot | None:
        """Return the assertion in effect, including mutable metadata."""
        source = self._assertions_source()
        superseded = (
            "superseded_count"
            if source == INT_BALANCE_ASSERTIONS_MERGED.full_name
            else "0"
        )
        row = self._db.execute(
            f"""
            SELECT
                account_id, assertion_date, balance, notes, created_at, updated_at,
                {superseded}
            FROM {source}
            WHERE account_id = ? AND assertion_date = ?
            """,
            [account_id, assertion_date],
        ).fetchone()
        if row is None:
            return None
        return _assertion_snapshot_from_db(row)

    # --- Reads ---

    def current_balances(
        self,
        account_ids: list[str] | None = None,
        as_of_date: date | None = None,
    ) -> BalanceObservationListPayload:
        """Most recent balance per account; optionally as-of a date."""
        params: list[object] = []
        where_parts: list[str] = []
        if account_ids:
            placeholders = ",".join("?" for _ in account_ids)
            where_parts.append(f"account_id IN ({placeholders})")
            params.extend(account_ids)
        if as_of_date is not None:
            where_parts.append("balance_date <= ?")
            params.append(as_of_date)
        where_sql = (" WHERE " + " AND ".join(where_parts)) if where_parts else ""
        sql = f"""
            WITH ranked AS (
                SELECT
                    account_id, balance_date, balance,
                    is_observed, observation_source, reconciliation_delta,
                    currency_code,
                    ROW_NUMBER() OVER (
                        PARTITION BY account_id ORDER BY balance_date DESC
                    ) AS _rn
                FROM {FCT_BALANCES_DAILY.full_name}
                {where_sql}
            )
            SELECT account_id, balance_date, balance,
                   is_observed, observation_source, reconciliation_delta,
                   currency_code
            FROM ranked WHERE _rn = 1
            ORDER BY account_id
        """  # placeholders parameterized via params list above
        return BalanceObservationListPayload(
            observations=[
                _observation_row_from_db(row)
                for row in self._db.execute(sql, params).fetchall()
            ]
        )

    def history(
        self,
        account_id: str,
        from_date: date | None = None,
        to_date: date | None = None,
    ) -> BalanceObservationListPayload:
        """Per-account balance time series."""
        sql = f"""
            SELECT account_id, balance_date, balance,
                   is_observed, observation_source, reconciliation_delta,
                   currency_code
            FROM {FCT_BALANCES_DAILY.full_name}
            WHERE account_id = ?
        """
        params: list[object] = [account_id]
        if from_date is not None:
            sql += " AND balance_date >= ?"
            params.append(from_date)
        if to_date is not None:
            sql += " AND balance_date <= ?"
            params.append(to_date)
        sql += " ORDER BY balance_date"
        return BalanceObservationListPayload(
            observations=[
                _observation_row_from_db(row)
                for row in self._db.execute(sql, params).fetchall()
            ]
        )

    def reconcile(
        self,
        account_ids: list[str] | None = None,
        threshold: Decimal = Decimal("0.01"),
    ) -> BalanceObservationListPayload:
        """Days with abs(reconciliation_delta) > threshold."""
        params: list[object] = [threshold]
        where = ""
        if account_ids:
            placeholders = ",".join("?" for _ in account_ids)
            where = f" AND account_id IN ({placeholders})"
            params.extend(account_ids)
        sql = f"""
            SELECT account_id, balance_date, balance,
                   is_observed, observation_source, reconciliation_delta,
                   currency_code
            FROM {FCT_BALANCES_DAILY.full_name}
            WHERE reconciliation_delta IS NOT NULL
              AND ABS(reconciliation_delta) > ? {where}
            ORDER BY account_id, balance_date DESC
        """  # placeholders parameterized
        return BalanceObservationListPayload(
            observations=[
                _observation_row_from_db(row)
                for row in self._db.execute(sql, params).fetchall()
            ]
        )
