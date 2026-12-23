"""System-status service: data inventory + queue counts + pipeline freshness."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

import duckdb

from moneybin.database import Database, check_core_schema_drift
from moneybin.db_lock import live_writer
from moneybin.repositories.gsheet_connections_repo import GSheetConnectionsRepo
from moneybin.services.categorization import CategorizationService
from moneybin.services.matching_service import MatchingService
from moneybin.services.review_service import ReviewService
from moneybin.services.transform_service import TransformService
from moneybin.services.withheld_accounts import withheld_accounts_or_none
from moneybin.services.withheld_notice import WithheldAccounts
from moneybin.tables import DIM_ACCOUNTS, FCT_TRANSACTIONS, IMPORT_LOG, MODEL_FRESHNESS
from moneybin.utils.db_processes import describe_process, find_blocking_processes

logger = logging.getLogger(__name__)


def database_connections(db_path: Path) -> dict[str, list[dict[str, Any]]]:
    """Merge file-lock writer metadata with lsof-derived reader enumeration.

    Needs no database connection, so it answers while a writer holds the lock.
    Returns the empty-shape ``{"writers": [], "readers": []}`` when neither
    source reports anything. A writer is reported only when a process actually
    holds the file lock (``live_writer``) — the persisted metadata file
    alone is not enough, since it outlives the holder. Tolerates a corrupted
    lock file by treating it as no-writer-info — the lock-file payload is
    best-effort observability, not a correctness contract. The writer's pid is
    filtered out of the reader list to avoid double-listing the writer process.
    """
    writers: list[dict[str, Any]] = []
    writer_pid: int | None = None
    # live_writer resolves db_path itself for the lock file; resolving here
    # too keeps the lsof reader scan on the same inode for a symlinked path.
    resolved = db_path.resolve()
    metadata = live_writer(db_path)
    if metadata is not None:
        writer_pid = metadata["pid"]
        writers.append(metadata)

    # A writer can time out and release the advisory lock while a DuckDB reader
    # still blocks the next write, so recovery diagnostics must enumerate
    # readers independently of the current writer-lock state.
    readers: list[dict[str, Any]] = []
    for proc in find_blocking_processes(resolved):
        if writer_pid is not None and proc["pid"] == writer_pid:
            continue  # Avoid double-listing the writer as a reader
        readers.append({
            "pid": int(proc["pid"]),
            "command": describe_process(
                str(proc.get("cmdline") or proc.get("command", ""))
            ),
        })

    return {"writers": writers, "readers": readers}


@dataclass(frozen=True)
class SystemStatus:
    """Snapshot of data inventory and pending review queue counts."""

    accounts_count: int
    transactions_count: int
    transactions_date_range: tuple[date | None, date | None]
    last_import_at: date | None
    matches_pending: int
    account_links_pending: int
    merchant_links_pending: int
    security_links_pending: int
    categorize_pending: int
    transforms_pending: bool
    transforms_last_apply_at: datetime | None
    schema_drift: dict[str, list[str]]
    transforms_missing_models: tuple[str, ...] = ()
    withheld: WithheldAccounts = field(default_factory=WithheldAccounts)


@dataclass(slots=True)
class ModelFreshness:
    """Freshness facts for a single SQLMesh model.

    See docs/specs/core-updated-at-convention.md for column semantics.
    """

    model_name: str
    last_changed_at: datetime | None
    last_applied_at: datetime | None
    last_executed_at: datetime | None = None
    model_kind: str | None = None


class SystemService:
    """Data inventory and review queue aggregation for system-level status."""

    def __init__(self, db: Database) -> None:
        """Bind to an open Database connection."""
        self._db = db

    def status(self) -> SystemStatus:
        """Return a current snapshot of data inventory and pending queue counts."""
        accounts_count = self._count_accounts()
        transactions_count, min_date, max_date = self._query_transactions()
        last_import_at = self._last_import_at()
        from moneybin.services.account_links_service import AccountLinksService
        from moneybin.services.account_name_reviews_service import (
            AccountNameReviewsService,
        )
        from moneybin.services.investment_matching_service import (
            InvestmentMatchingService,
        )
        from moneybin.services.merchant_links_service import MerchantLinksService
        from moneybin.services.security_links_service import SecurityLinksService

        categorization = CategorizationService(self._db)
        uncategorized = categorization.count_uncategorized()
        review = ReviewService(
            MatchingService(self._db),
            categorization,
            AccountLinksService(self._db),
            MerchantLinksService(self._db),
            SecurityLinksService(self._db),
            InvestmentMatchingService(self._db),
            AccountNameReviewsService(self._db),
        ).status()
        freshness = TransformService(self._db).freshness()
        schema_drift = check_core_schema_drift(self._db)

        logger.info(
            f"System status: {accounts_count} accounts, {transactions_count} transactions, "
            f"{review.matches_pending} matches pending, {uncategorized} uncategorized, "
            f"transforms_pending={freshness.pending}"
        )
        return SystemStatus(
            accounts_count=accounts_count,
            transactions_count=transactions_count,
            transactions_date_range=(min_date, max_date),
            last_import_at=last_import_at,
            matches_pending=review.matches_pending,
            account_links_pending=review.account_links_pending,
            merchant_links_pending=review.merchant_links_pending,
            security_links_pending=review.security_links_pending,
            categorize_pending=uncategorized,
            transforms_pending=freshness.pending,
            transforms_last_apply_at=freshness.last_apply_at,
            transforms_missing_models=freshness.missing_models,
            schema_drift=schema_drift,
            withheld=withheld_accounts_or_none(self._db),
        )

    def gsheet_connections(self) -> list[dict[str, Any]]:
        """Return every Google Sheets connection row, or none before init.

        Narrowed to ``CatalogException`` (the table absent on a bare database)
        so real DB/query problems surface instead of reading as zero
        connections and suppressing recovery hints.
        """
        try:
            return GSheetConnectionsRepo(self._db).list_all()
        except duckdb.CatalogException:
            return []

    def _count_accounts(self) -> int:
        try:
            row = self._db.execute(
                f"SELECT COUNT(*) FROM {DIM_ACCOUNTS.full_name}"  # TableRef constant, not user input
            ).fetchone()
            return int(row[0]) if row else 0
        except Exception:  # core schema may not exist before first transform
            return 0

    def _query_transactions(self) -> tuple[int, date | None, date | None]:
        try:
            row = self._db.execute(
                f"""
                SELECT
                    COUNT(*),
                    MIN(transaction_date),
                    MAX(transaction_date)
                FROM {FCT_TRANSACTIONS.full_name}
                """  # TableRef constant, not user input
            ).fetchone()
        except Exception:  # core schema may not exist before first transform
            return 0, None, None
        if not row:
            return 0, None, None
        count = int(row[0])
        min_date: date | None = row[1]
        max_date: date | None = row[2]
        return count, min_date, max_date

    def _last_import_at(self) -> date | None:
        """Return the date of the most recent completed import, or None."""
        try:
            row = self._db.execute(
                f"""
                SELECT MAX(completed_at)::DATE
                FROM {IMPORT_LOG.full_name}
                WHERE status = 'complete'
                """  # TableRef constant, not user input
            ).fetchone()
            return row[0] if row and row[0] is not None else None
        except Exception:  # table may not exist before first import
            return None

    def model_freshness(self, model_name: str) -> ModelFreshness | None:
        """Return freshness for one SQLMesh model, or None if not yet applied.

        Reads from meta.model_freshness; returns None when the model has never
        been materialized (no row in sqlmesh._snapshots) or when the view
        itself does not yet exist (fresh DB, no `sqlmesh apply` yet).
        """
        try:
            row = self._db.execute(
                "SELECT last_changed_at, last_applied_at, last_executed_at, model_kind "
                f"FROM {MODEL_FRESHNESS.full_name} "  # MODEL_FRESHNESS is a TableRef constant
                "WHERE model_name = ?",
                [model_name],
            ).fetchone()
        except Exception:  # view may not exist before first transform
            return None
        if row is None:
            return None
        return ModelFreshness(
            model_name=model_name,
            last_changed_at=row[0],
            last_applied_at=row[1],
            last_executed_at=row[2],
            model_kind=row[3],
        )
