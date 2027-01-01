"""Stage 5: Tabular data extractor.

Handles raw table writes via Database.ingest_dataframe(). Batch lifecycle
(``ImportLogRepo``) is owned by the caller (``ImportService``) — this
extractor no longer touches it, so the extractors layer stays below
services/repositories (see `.claude/rules/design-principles.md`).

Format detection, reading, column mapping and transforms live in the neighbor
modules (``format_detector``, ``readers``, ``column_mapper``, ``transforms``).
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from pathlib import Path

import polars as pl

from moneybin.database import Database
from moneybin.tables import TABULAR_ACCOUNTS, TABULAR_TRANSACTIONS

logger = logging.getLogger(__name__)


def stated_currencies(transactions: pl.DataFrame) -> dict[str, str]:
    """The one currency each account's rows name, keyed by ``source_account_key``.

    An account whose rows name several is absent: none of them is the account's.
    """
    codes = transactions.select(
        "source_account_key",
        pl.col("currency").cast(pl.String).str.strip_chars().str.to_uppercase(),
    ).filter(pl.col("currency").str.contains(r"^[A-Z]{3}$"))
    one_each = codes.unique().filter(pl.len().over("source_account_key") == 1)
    return dict(one_each.iter_rows())


def account_default_currencies(
    db: Database,
    keys: Iterable[str],
    *,
    source_type: str,
    source_origin: str,
    home_currency: str | None,
) -> dict[str, str | None]:
    """The currency each account falls back to when nothing states one.

    Importing the same file or sheet again replaces the account's row. So a
    currency it stated before carries on as the default, else the first default
    it was given, and a newer home currency never relabels it.
    """
    recorded = dict(
        db.execute(
            f"""
            SELECT
                source_account_key,
                COALESCE(
                    ARG_MAX(currency, extracted_at),
                    ARG_MIN(default_currency, extracted_at)
                )
            FROM {TABULAR_ACCOUNTS.full_name}
            WHERE source_type = ? AND source_origin = ?
              AND COALESCE(currency, default_currency) IS NOT NULL
            GROUP BY source_account_key
            """,  # noqa: S608  # TableRef constant, values are parameterized
            [source_type, source_origin],
        ).fetchall()
    )
    return {key: recorded.get(key, home_currency) for key in keys}


def build_account_dataframe(
    *,
    acct_id_to_name: dict[str, str],
    source_label_by_key: dict[str, str],
    label_parsed_by_key: dict[str, tuple[str, str | None]],
    number_last4_by_key: dict[str, str | None],
    institution_by_key: dict[str, str | None],
    file_path: Path,
    source_type: str,
    source_origin: str,
    import_id: str,
    currency_by_key: dict[str, str],
    default_currency_by_key: dict[str, str | None],
) -> pl.DataFrame:
    """One raw.tabular_accounts row per unique account this file presents.

    Every dict is keyed by native account key (``source_account_key``) and
    populated by the caller's source-account enumeration — this function only
    shapes the row, it does not decide identity, naming, or institution.

    ``account_label`` and ``institution_name`` are decided by the caller
    before any row is written, because the mint report has to state the same
    value this stage stores — two spellings of one expression is how the
    reported name and the stored one used to drift apart.

    ``account_number_masked`` reuses the caller's parsed last4
    (``label_parsed_by_key``), falling back to the mapped account-number
    column's last4 (``number_last4_by_key``) — never a second parse pass.
    """
    unique_ids = sorted(acct_id_to_name.keys())
    account_number_masked: dict[str, str | None] = {}
    for aid in unique_ids:
        l4 = label_parsed_by_key[aid][1] or number_last4_by_key.get(aid)
        account_number_masked[aid] = f"****{l4}" if l4 else None
    return pl.DataFrame({
        "source_account_key": unique_ids,
        "account_name": [acct_id_to_name[aid] for aid in unique_ids],
        "account_label": [source_label_by_key.get(aid) for aid in unique_ids],
        "account_number": [None] * len(unique_ids),
        "account_number_masked": [account_number_masked[aid] for aid in unique_ids],
        "account_type": [None] * len(unique_ids),
        "institution_name": [institution_by_key.get(aid) for aid in unique_ids],
        "currency": [currency_by_key.get(aid) for aid in unique_ids],
        "source_file": [str(file_path)] * len(unique_ids),
        "source_type": [source_type] * len(unique_ids),
        "source_origin": [source_origin] * len(unique_ids),
        "import_id": [import_id] * len(unique_ids),
        "default_currency": [default_currency_by_key.get(aid) for aid in unique_ids],
    })


class TabularExtractor:
    """Load tabular data into DuckDB raw tables with batch tracking.

    Caller manages the Database connection lifetime per ADR-010:

        with get_database(read_only=False) as db:
            extractor = TabularExtractor(db)
            extractor.load_transactions(df)
    """

    def __init__(self, db: Database) -> None:
        """Use the caller-owned Database connection (ADR-010)."""
        self.db = db

    def load_transactions(self, df: pl.DataFrame) -> int:
        """Write transactions to raw.tabular_transactions; return count loaded."""
        if len(df) == 0:
            return 0
        table = TABULAR_TRANSACTIONS.full_name
        self.db.ingest_dataframe(
            table, self.db.table_frame(table, df.to_dicts()), on_conflict="upsert"
        )
        logger.info(f"Loaded {len(df)} transactions")
        return len(df)

    def load_accounts(self, df: pl.DataFrame) -> int:
        """Write accounts to raw.tabular_accounts; return count loaded."""
        if len(df) == 0:
            return 0
        self.db.ingest_dataframe(TABULAR_ACCOUNTS.full_name, df, on_conflict="upsert")
        logger.info(f"Loaded {len(df)} accounts")
        return len(df)
