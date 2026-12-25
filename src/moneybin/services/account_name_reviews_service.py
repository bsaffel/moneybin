"""Read the accounts whose names MoneyBin is unsure of.

Read-only: ``AccountService.settings_update(account_name=...)`` settles a
review. See ``docs/specs/account-names.md`` Requirements 17-20.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime

import duckdb

from moneybin.database import Database
from moneybin.tables import (
    ACCOUNT_LINK_DECISIONS,
    ACCOUNT_NAME_REVIEWS,
    DIM_ACCOUNTS,
    FCT_TRANSACTIONS,
)

# An account in an undecided merge proposal waits, on either side of it: the
# merge may make the question moot. An account core has not built yet waits too,
# because it cannot be renamed until then.
_PENDING_FROM = f"""
    FROM {ACCOUNT_NAME_REVIEWS.full_name} AS r
    JOIN {DIM_ACCOUNTS.full_name} AS a ON a.account_id = r.account_id
    WHERE r.status = 'pending'
      AND NOT EXISTS (
          SELECT 1 FROM {ACCOUNT_LINK_DECISIONS.full_name} AS d
          WHERE d.status = 'pending' AND d.reversed_at IS NULL
            AND r.account_id IN (d.provisional_account_id, d.candidate_account_id)
      )
"""  # TableRef constants, no user values


@dataclass(frozen=True, slots=True)
class PendingAccountName:
    """One account to ask about, with what identifies it to its owner."""

    account_id: str
    account_name: str
    institution_name: str | None
    account_subtype: str | None
    last_four: str | None
    first_transaction_date: date | None
    last_transaction_date: date | None
    transaction_count: int
    opened_at: datetime

    @property
    def date_range(self) -> str | None:
        """First to last transaction date; None without transactions."""
        if self.first_transaction_date is None:
            return None
        return f"{self.first_transaction_date} to {self.last_transaction_date}"


@dataclass(frozen=True, slots=True)
class SettledAccountName:
    """One closed review; ``account_name`` is None once the account was merged."""

    account_id: str
    account_name: str | None
    status: str
    decided_at: datetime | None
    decided_by: str | None


class AccountNameReviewsService:
    """Counts and rows of the account-name review queue."""

    def __init__(self, db: Database) -> None:
        """Bind to an open Database connection."""
        self._db = db

    def count_pending(self) -> int:
        """How many accounts to ask about; 0 before the tables exist."""
        return self._count(f"SELECT COUNT(*) {_PENDING_FROM}")  # constant SQL

    def count_history(self) -> int:
        """How many name reviews are closed."""
        return self._count(
            f"SELECT COUNT(*) FROM {ACCOUNT_NAME_REVIEWS.full_name} "  # TableRef constant
            "WHERE status <> 'pending'"
        )

    def pending(self, *, limit: int | None = None) -> list[PendingAccountName]:
        """Accounts to ask about, in ``account_id`` order."""
        try:
            rows = self._db.execute(
                f"""
                WITH asked AS (
                    SELECT
                        r.account_id,
                        r.opened_at,
                        a.account_name,
                        a.institution_name,
                        COALESCE(a.account_subtype, a.account_type) AS account_subtype,
                        a.last_four
                    {_PENDING_FROM}
                    ORDER BY r.account_id
                    LIMIT ?
                )
                SELECT
                    q.account_id,
                    q.account_name,
                    q.institution_name,
                    q.account_subtype,
                    q.last_four,
                    MIN(t.transaction_date),
                    MAX(t.transaction_date),
                    COUNT(t.transaction_id),
                    q.opened_at
                FROM asked AS q
                LEFT JOIN {FCT_TRANSACTIONS.full_name} AS t
                  ON t.account_id = q.account_id
                GROUP BY ALL
                ORDER BY q.account_id
                """,  # TableRef constants; limit parameterized
                [limit],
            ).fetchall()
        except duckdb.CatalogException:
            return []
        return [PendingAccountName(*row) for row in rows]

    def history(self) -> list[SettledAccountName]:
        """Closed reviews, newest decision first."""
        try:
            rows = self._db.execute(
                f"""
                SELECT
                    r.account_id, a.account_name, r.status, r.decided_at, r.decided_by
                FROM {ACCOUNT_NAME_REVIEWS.full_name} AS r
                LEFT JOIN {DIM_ACCOUNTS.full_name} AS a ON a.account_id = r.account_id
                WHERE r.status <> 'pending'
                ORDER BY r.decided_at DESC, r.account_id
                """  # TableRef constants
            ).fetchall()
        except duckdb.CatalogException:
            return []
        return [SettledAccountName(*row) for row in rows]

    def _count(self, sql: str) -> int:
        try:
            row = self._db.execute(sql).fetchone()
        except duckdb.CatalogException:
            return 0
        return int(row[0]) if row else 0
