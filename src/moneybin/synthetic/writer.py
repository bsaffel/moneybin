"""Write generated synthetic data to raw tables and ground truth.

Routes transactions to OFX or CSV raw tables based on account source_type.
Computes running balances for CSV accounts. Creates the synthetic schema
and ground_truth table on demand.
"""

from __future__ import annotations

import logging
from collections import Counter
from datetime import UTC, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import polars as pl

from moneybin.database import Database
from moneybin.repositories.account_links_repo import AccountLinksRepo
from moneybin.repositories.import_log_repo import ImportLogRepo
from moneybin.synthetic.category_mapping import to_canonical
from moneybin.synthetic.models import (
    GeneratedAccount,
    GeneratedTransaction,
    GenerationResult,
)
from moneybin.synthetic.reset import SYNTHETIC_SOURCE_PREFIX
from moneybin.tables import (
    ACCOUNT_LINKS,
    GROUND_TRUTH,
    OFX_ACCOUNTS,
    OFX_BALANCES,
    OFX_TRANSACTIONS,
    TABULAR_ACCOUNTS,
    TABULAR_TRANSACTIONS,
)
from moneybin.utils.slugify import slugify

logger = logging.getLogger(__name__)

_GROUND_TRUTH_DDL_PATH = (
    Path(__file__).resolve().parents[1]
    / "sql"
    / "schema"
    / "synthetic_ground_truth.sql"
)
_ground_truth_ddl: str | None = None

# Currency is written at the account grain (OFX balance CURDEF, tabular account
# column) and deliberately not onto individual transactions: a real OFX file
# omits per-transaction <CURRENCY> when it matches the statement default, so
# omitting it here keeps the fixture faithful and exercises the
# account-inheritance path in core.fct_transactions. Before M1K.1 removed
# dim_accounts' blind 'USD' default, the generator could omit currency entirely
# and the default covered for it; `moneybin demo` then failed its own doctor
# check on 331 unknown-currency rows. Each account carries its own code, so a
# mis-threaded value here is a wrong currency rather than a missing one — the
# same doctor check is still what catches it.


# Marks a link this generator wrote, so the reset guard can tell it from the user's.
SYNTHETIC_LINK_PREFIX = "synthetic-"


def _source_file(result: GenerationResult, suffix: str | int) -> str:
    return f"{SYNTHETIC_SOURCE_PREFIX}{result.persona}/{result.seed}/{suffix}"


def _source_origin(acct: GeneratedAccount, result: GenerationResult) -> str:
    """The feed an account's rows come from: its institution, or the persona's CSVs."""
    if acct.source_type == "ofx":
        return acct.institution
    return f"synthetic_{result.persona}"


def _account_type_to_ofx(account_type: str) -> str:
    """Map persona account type to OFX account type."""
    mapping = {
        "checking": "CHECKING",
        "savings": "SAVINGS",
        "credit_card": "CREDITCARD",
    }
    return mapping.get(account_type, "CHECKING")


class SyntheticWriter:
    """Write a GenerationResult to raw tables and synthetic.ground_truth.

    Args:
        db: Database instance.
    """

    def __init__(self, db: Database) -> None:  # noqa: D107  # args documented in class docstring
        self._db = db
        # One batch per source origin, so `import history` lists each seeded feed.
        self._import_ids: dict[str, str] = {}

    def _create_synthetic_schema(self) -> None:
        """Create the synthetic schema and ground_truth table on demand."""
        global _ground_truth_ddl  # module-level cache, read once
        if _ground_truth_ddl is None:
            _ground_truth_ddl = _GROUND_TRUTH_DDL_PATH.read_text()
        self._db.execute(_ground_truth_ddl)

    def write(self, result: GenerationResult) -> dict[str, int]:
        """Write all generated data to the database.

        Args:
            result: Complete generation output.

        Returns:
            Row counts per table written.
        """
        self._create_synthetic_schema()
        now = datetime.now(UTC)
        counts: dict[str, int] = {}
        account_lookup = {a.name: a for a in result.accounts}

        # Split accounts by source_type
        ofx_accts = [a for a in result.accounts if a.source_type == "ofx"]
        csv_accts = [a for a in result.accounts if a.source_type == "csv"]

        self._begin_imports(result)

        if ofx_accts:
            counts["ofx_accounts"] = self._write_ofx_accounts(ofx_accts, result, now)
            counts["ofx_balances"] = self._write_ofx_balances(ofx_accts, result, now)
        if csv_accts:
            counts["tabular_accounts"] = self._write_tabular_accounts(
                csv_accts, result, now
            )

        self._link_accounts(result)

        ofx_txns: list[GeneratedTransaction] = []
        csv_txns: list[GeneratedTransaction] = []
        for t in result.transactions:
            if account_lookup[t.account_name].source_type == "ofx":
                ofx_txns.append(t)
            else:
                csv_txns.append(t)

        if ofx_txns:
            counts["ofx_transactions"] = self._write_ofx_transactions(
                ofx_txns, account_lookup, result, now
            )
        if csv_txns:
            counts["tabular_transactions"] = self._write_tabular_transactions(
                csv_txns, account_lookup, result, now
            )

        self._finalize_imports(result, account_lookup)

        counts["ground_truth"] = self._write_ground_truth(result, account_lookup, now)
        logger.info(f"Wrote synthetic data: {counts}")
        return counts

    def _begin_imports(self, result: GenerationResult) -> None:
        """Open one import batch per source, replacing an earlier run's."""
        repo = ImportLogRepo(self._db)
        self._import_ids = {}
        names: dict[str, list[str]] = {}
        for acct in result.accounts:
            names.setdefault(_source_origin(acct, result), []).append(acct.name)
        source_types = {
            _source_origin(acct, result): acct.source_type for acct in result.accounts
        }
        source_files = {o: _source_file(result, slugify(o)) for o in names}
        # Before any batch opens: the match is a prefix, and one feed's name can
        # start with another's.
        for source_file in source_files.values():
            repo.mark_reverted_under(source_file)
        for origin, account_names in names.items():
            self._import_ids[origin] = repo.begin_import(
                source_file=source_files[origin],
                source_type="ofx" if source_types[origin] == "ofx" else "csv",
                source_origin=origin,
                account_names=account_names,
            )

    def _finalize_imports(
        self, result: GenerationResult, account_lookup: dict[str, GeneratedAccount]
    ) -> None:
        """Close each batch with the transactions it wrote."""
        repo = ImportLogRepo(self._db)
        loaded = Counter(
            _source_origin(account_lookup[t.account_name], result)
            for t in result.transactions
        )
        for origin, import_id in self._import_ids.items():
            repo.finalize_import(
                import_id,
                status="complete",
                rows_total=loaded[origin],
                rows_imported=loaded[origin],
                outcome="imported",
            )

    def _link_accounts(self, result: GenerationResult) -> None:
        """Link each generated account, as an import would; staging requires it.

        The generated id is already synthetic, so it links to itself and the
        ground truth keeps naming the account it was generated for.
        """
        repo = AccountLinksRepo(self._db)
        linked = {
            row[0]
            for row in self._db.execute(
                f"SELECT link_id FROM {ACCOUNT_LINKS.full_name}"  # noqa: S608  # TableRef constant
            ).fetchall()
        }
        for acct in result.accounts:
            link_id = f"{SYNTHETIC_LINK_PREFIX}{acct.account_id}"
            if link_id in linked:
                continue  # a reset clears raw rows, not app state
            is_ofx = acct.source_type == "ofx"
            repo.insert(
                link_id=link_id,
                account_id=acct.account_id,
                ref_kind="source_native",
                ref_value=acct.account_id,
                source_type="ofx" if is_ofx else "csv",
                source_origin=_source_origin(acct, result),
                decided_by="auto",
                actor="synthetic",
            )

    def _write_ofx_accounts(
        self,
        accounts: list[GeneratedAccount],
        result: GenerationResult,
        now: datetime,
    ) -> int:
        rows: list[dict[str, Any]] = []
        for acct in accounts:
            rows.append({
                "source_account_key": acct.account_id,
                "routing_number": None,
                "account_type": _account_type_to_ofx(acct.account_type),
                "institution_org": acct.institution,
                "institution_fid": None,
                "source_origin": acct.institution,
                "source_file": _source_file(result, slugify(acct.name)),
                "import_id": self._import_ids[acct.institution],
                "extracted_at": now,
            })
        df = pl.DataFrame(rows)
        self._db.ingest_dataframe(OFX_ACCOUNTS.full_name, df, on_conflict="upsert")
        return len(rows)

    def _write_ofx_balances(
        self,
        accounts: list[GeneratedAccount],
        result: GenerationResult,
        now: datetime,
    ) -> int:
        rows: list[dict[str, Any]] = []
        # The day BEFORE the run's first transaction. `core.fct_balances_daily`
        # treats an observed balance as final for its day, so an anchor stamped
        # on the first transaction date swallows that day's activity and the
        # account's closing balance comes out short by the day-one net. The
        # tabular writer starts its running balance at `opening_balance + first
        # transaction`; dating the anchor a day earlier is what makes one
        # persona field mean one thing on both paths.
        opening_dt = datetime.combine(result.start_date, time(), UTC) - timedelta(
            days=1
        )
        for acct in accounts:
            rows.append({
                "source_account_key": acct.account_id,
                "source_origin": acct.institution,
                "statement_start_date": opening_dt,
                "statement_end_date": opening_dt,
                "statement_start_source_date": opening_dt.date(),
                "statement_end_source_date": opening_dt.date(),
                "ledger_balance": Decimal(str(round(acct.opening_balance, 2))),
                "ledger_balance_date": opening_dt,
                "ledger_balance_source_date": opening_dt.date(),
                "available_balance": None,
                "currency_code": acct.currency_code,
                "source_file": _source_file(result, slugify(acct.name)),
                "import_id": self._import_ids[acct.institution],
                "extracted_at": now,
            })
        df = pl.DataFrame(rows)
        self._db.ingest_dataframe(OFX_BALANCES.full_name, df, on_conflict="upsert")
        return len(rows)

    def _write_ofx_transactions(
        self,
        txns: list[GeneratedTransaction],
        account_lookup: dict[str, GeneratedAccount],
        result: GenerationResult,
        now: datetime,
    ) -> int:
        rows: list[dict[str, Any]] = []
        for txn in txns:
            acct = account_lookup[txn.account_name]
            rows.append({
                "source_transaction_id": txn.transaction_id,
                "source_account_key": acct.account_id,
                "source_origin": acct.institution,
                "transaction_type": txn.transaction_type,
                "date_posted": datetime.combine(txn.date, time(), UTC),
                "date_posted_source_date": txn.date,
                "amount": Decimal(str(round(txn.amount, 2))),
                "payee": txn.description,
                "memo": None,
                "check_number": None,
                "source_file": _source_file(result, txn.date.year),
                "import_id": self._import_ids[acct.institution],
                "extracted_at": now,
            })
        df = pl.DataFrame(rows)
        self._db.ingest_dataframe(OFX_TRANSACTIONS.full_name, df, on_conflict="upsert")
        return len(rows)

    def _write_tabular_accounts(
        self,
        accounts: list[GeneratedAccount],
        result: GenerationResult,
        now: datetime,
    ) -> int:
        rows: list[dict[str, Any]] = []
        for acct in accounts:
            rows.append({
                "source_account_key": acct.account_id,
                "account_name": acct.name,
                "account_type": acct.account_type,
                "institution_name": acct.institution,
                "currency": acct.currency_code,
                "source_file": _source_file(result, slugify(acct.name)),
                "source_type": "csv",
                "source_origin": _source_origin(acct, result),
                "import_id": self._import_ids[_source_origin(acct, result)],
                "extracted_at": now,
            })
        df = pl.DataFrame(rows)
        self._db.ingest_dataframe(TABULAR_ACCOUNTS.full_name, df, on_conflict="upsert")
        return len(rows)

    def _write_tabular_transactions(
        self,
        txns: list[GeneratedTransaction],
        account_lookup: dict[str, GeneratedAccount],
        result: GenerationResult,
        now: datetime,
    ) -> int:
        # Group by account and sort by date for running balance
        by_account: dict[str, list[GeneratedTransaction]] = {}
        for txn in txns:
            by_account.setdefault(txn.account_name, []).append(txn)

        rows: list[dict[str, Any]] = []
        for acct_name, acct_txns in by_account.items():
            acct = account_lookup[acct_name]
            acct_txns.sort(key=lambda t: (t.date, t.transaction_id))
            balance = acct.opening_balance
            for txn in acct_txns:
                balance += txn.amount
                rows.append({
                    "transaction_id": txn.transaction_id,
                    "source_account_key": acct.account_id,
                    "transaction_date": txn.date,
                    "amount": Decimal(str(round(txn.amount, 2))),
                    "description": txn.description,
                    "status": "Posted",
                    "balance": Decimal(str(round(balance, 2))),
                    "source_file": _source_file(result, txn.date.year),
                    "source_type": "csv",
                    "source_origin": _source_origin(acct, result),
                    "import_id": self._import_ids[_source_origin(acct, result)],
                    "extracted_at": now,
                })

        # Newest first, like a bank export: core.fct_balances_daily finds a day's
        # close from file order, and without a row number falls back to the day's
        # lowest balance.
        rows.sort(
            key=lambda r: (r["transaction_date"], r["transaction_id"]), reverse=True
        )
        rows_per_file: Counter[str] = Counter()
        for row in rows:
            rows_per_file[row["source_file"]] += 1
            row["row_number"] = rows_per_file[row["source_file"]]

        df = pl.DataFrame(rows)
        self._db.ingest_dataframe(
            TABULAR_TRANSACTIONS.full_name, df, on_conflict="upsert"
        )
        return len(rows)

    def _write_ground_truth(
        self,
        result: GenerationResult,
        account_lookup: dict[str, GeneratedAccount],
        now: datetime,
    ) -> int:
        rows: list[dict[str, Any]] = []
        for txn in result.transactions:
            acct = account_lookup[txn.account_name]
            rows.append({
                "source_transaction_id": txn.transaction_id,
                "account_id": acct.account_id,
                "expected_category": to_canonical(txn.category),
                "transfer_pair_id": txn.transfer_pair_id,
                "persona": result.persona,
                "seed": result.seed,
                "generated_at": now,
            })
        df = pl.DataFrame(rows)
        self._db.ingest_dataframe(GROUND_TRUTH.full_name, df, on_conflict="upsert")
        return len(rows)
