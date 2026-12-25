"""Audited writes to ``app.account_name_reviews`` (names MoneyBin is unsure of).

One row per account MoneyBin asked about, once. A review never blocks the
account. See ``docs/specs/account-names.md`` Requirements 17-20.
"""

from __future__ import annotations

import logging
from typing import ClassVar, Literal

from moneybin.metrics.registry import ACCOUNT_NAME_REVIEWS_PENDING
from moneybin.repositories.base import BaseRepo
from moneybin.tables import ACCOUNT_NAME_REVIEWS, TableRef

logger = logging.getLogger(__name__)


class AccountNameReviewsRepo(BaseRepo):
    """Audited CRUD over ``app.account_name_reviews``."""

    repository: ClassVar[str] = "account_name_reviews"
    table_ref: ClassVar[TableRef] = ACCOUNT_NAME_REVIEWS
    pk_columns: ClassVar[tuple[str, ...]] = ("account_id",)
    columns = ("account_id", "status", "opened_at", "decided_at", "decided_by")
    watermark_columns: ClassVar[tuple[str, ...]] = ("opened_at", "decided_at")

    def status(self, account_id: str) -> str | None:
        """This account's review status; ``None`` when it was never asked about."""
        row = self._read_row(account_id)
        return None if row is None else str(row["status"])

    def open(self, account_id: str, *, actor: str, in_outer_txn: bool = False) -> bool:
        """Ask about this account's name, unless it was asked about before."""
        with self._transaction(in_outer_txn=in_outer_txn):
            if self._read_row(account_id) is not None:
                return False
            self._audited_write(
                f"INSERT INTO {ACCOUNT_NAME_REVIEWS.full_name} "  # noqa: S608  # TableRef; values parameterized
                "(account_id, status, opened_at) VALUES (?, 'pending', CURRENT_TIMESTAMP)",
                [account_id],
                key=account_id,
                before=None,
                action="account_name_review.open",
                actor=actor,
            )
        return True

    def close(
        self,
        account_id: str,
        *,
        status: Literal["kept", "renamed", "merged"],
        actor: str,
        in_outer_txn: bool = False,
    ) -> bool:
        """Settle a pending review; do nothing when there is none."""
        with self._transaction(in_outer_txn=in_outer_txn):
            before = self._read_row(account_id)
            if before is None or before["status"] != "pending":
                return False
            self._audited_write(
                f"UPDATE {ACCOUNT_NAME_REVIEWS.full_name} "  # noqa: S608  # TableRef; values parameterized
                "SET status = ?, decided_at = CURRENT_TIMESTAMP, decided_by = ? "
                "WHERE account_id = ?",
                [status, actor, account_id],
                key=account_id,
                before=before,
                action="account_name_review.close",
                actor=actor,
            )
        return True

    def refresh_pending_gauge(self) -> None:
        """Set the pending gauge from the table; a failure is logged, not raised."""
        try:
            row = self._db.execute(
                f"SELECT COUNT(*) FROM {ACCOUNT_NAME_REVIEWS.full_name} "  # noqa: S608  # TableRef constant
                "WHERE status = 'pending'"
            ).fetchone()
            ACCOUNT_NAME_REVIEWS_PENDING.set(int(row[0]) if row else 0)
        except Exception as exc:  # telemetry must not abort its caller
            logger.warning(
                f"Could not refresh the account-name review gauge: {type(exc).__name__}"
            )
