"""What finished imports brought in, read back from the rows they left."""

from __future__ import annotations

import json
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING, Any

import duckdb

from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo
from moneybin.services.account_resolver import fetch_account_names
from moneybin.tables import (
    ACCOUNT_LINKS,
    ACCOUNT_SETTINGS,
    DIM_ACCOUNTS,
    IMPORT_LOG,
    OFX_TRANSACTIONS,
    PDF_FORMATS,
    TABULAR_TRANSACTIONS,
)

if TYPE_CHECKING:
    from moneybin.database import Database
    from moneybin.services.import_service import CreatedAccount


# Every imported transaction with the account its accepted link names.
_LOADED_ROWS = f"""
WITH source_rows AS (
    SELECT import_id, 'ofx' AS source_type, source_origin, source_account_key,
           date_posted_source_date AS transaction_date,
           UPPER(NULLIF(TRIM(currency_code), '')) AS currency
    FROM {OFX_TRANSACTIONS.full_name}
    UNION ALL
    SELECT import_id, source_type, source_origin, source_account_key,
           transaction_date, UPPER(NULLIF(TRIM(currency), ''))
    FROM {TABULAR_TRANSACTIONS.full_name}
), loaded AS (
    SELECT source_rows.*, links.account_id
    FROM source_rows
    JOIN {ACCOUNT_LINKS.full_name} AS links
      ON links.status = 'accepted' AND links.ref_kind = 'source_native'
     AND links.source_type = source_rows.source_type
     AND links.source_origin = source_rows.source_origin
     AND links.ref_value = source_rows.source_account_key
)
"""  # TableRef constants


@dataclass(frozen=True, slots=True)
class LoadedAccount:
    """One account an import's transactions went into."""

    account_id: str
    account_name: str
    currencies: tuple[str, ...]
    """What this import's rows count in; several when the file mixes them."""
    rows_without_currency: int | None
    """Rows left out of every total; None until a refresh has read the account."""


@dataclass(frozen=True, slots=True)
class ImportFacts:
    """What one import batch holds."""

    accounts: tuple[LoadedAccount, ...] = ()
    date_from: date | None = None
    date_to: date | None = None
    rows_rejected: int = 0
    rejected_row_numbers: tuple[str, ...] = ()
    rows_skipped_trailing: int = 0
    """Lines after the last transaction, such as a printed total."""
    saved_pdf_format: str | None = None
    """The saved PDF layout this file was read with; None for any other file."""
    saved_sign_convention: str | None = None

    def as_fields(self) -> dict[str, Any]:
        """The keys a file's JSON row gains; read back from its batch."""
        return {
            "accounts": [
                {
                    "account_id": a.account_id,
                    "account_name": a.account_name,
                    "currencies": list(a.currencies),
                    "rows_without_currency": a.rows_without_currency,
                }
                for a in self.accounts
            ],
            "date_from": self.date_from.isoformat() if self.date_from else None,
            "date_to": self.date_to.isoformat() if self.date_to else None,
            "rows_rejected": self.rows_rejected,
            "rejected_row_numbers": list(self.rejected_row_numbers),
            "rows_skipped_trailing": self.rows_skipped_trailing,
            "saved_pdf_format": self.saved_pdf_format,
            "saved_sign_convention": self.saved_sign_convention,
        }


@dataclass(frozen=True, slots=True)
class HomeCurrencyChoice:
    """What the accounts of a profile with no home currency count in."""

    currencies: tuple[str, ...]
    some_unknown: bool


@dataclass(frozen=True, slots=True)
class ImportReceipt:
    """The facts behind one command's success receipt."""

    files: dict[str, ImportFacts]
    """By import id."""
    home_currency_choice: HomeCurrencyChoice | None = None
    """None once the profile has a home currency, or while there is no account."""


def read_import_receipt(
    db: Database,
    import_ids: Iterable[str | None],
    *,
    created: Sequence[CreatedAccount] = (),
) -> ImportReceipt:
    """Describe finished imports; call it after their refresh.

    ``created`` supplies the currency of accounts a failed or deferred refresh
    left out of ``core.dim_accounts``.
    """
    ids = sorted({import_id for import_id in import_ids if import_id})
    if not ids:
        return ImportReceipt(files={})
    currencies: dict[str, str | None] = {a.account_id: a.currency_code for a in created}
    currencies |= _account_currencies(db)
    files = _facts(db, ids, currencies)
    return ImportReceipt(
        files=files, home_currency_choice=_home_currency_choice(db, currencies)
    )


def _home_currency_choice(
    db: Database, currencies: dict[str, str | None]
) -> HomeCurrencyChoice | None:
    """Read the loaded rows too: a refresh may not have reached every account."""
    archived = {
        str(row[0])
        for row in db.execute(
            f"SELECT account_id FROM {ACCOUNT_SETTINGS.full_name} WHERE archived"  # TableRef constant
        ).fetchall()
    }
    rows = db.execute(
        f"""
        {_LOADED_ROWS}
        SELECT account_id, LIST(DISTINCT currency) FILTER (currency IS NOT NULL),
               COUNT(*) FILTER (currency IS NULL)
        FROM loaded GROUP BY account_id
        """  # TableRef constants
    ).fetchall()
    stated = {
        account_id: (codes or (), unstated)
        for account_id, codes, unstated in rows
        if account_id not in archived
    }
    in_use = {code for code in currencies.values() if code}
    in_use |= {code for codes, _ in stated.values() for code in codes}
    unknown = [
        account_id
        for account_id in currencies.keys() | stated.keys()
        if not currencies.get(account_id) and stated.get(account_id, ((), 1))[1]
    ]
    if not in_use and not unknown:
        return None
    if ProfileSettingsRepo(db).get_home_currency() is not None:
        return None
    return HomeCurrencyChoice(tuple(sorted(in_use)), some_unknown=bool(unknown))


def _account_currencies(db: Database) -> dict[str, str | None]:
    try:
        rows = db.execute(
            f"SELECT account_id, currency_code FROM {DIM_ACCOUNTS.full_name} "  # TableRef constant
            "WHERE NOT archived"
        ).fetchall()
    except duckdb.CatalogException:  # no refresh has built core yet
        return {}
    return {str(account_id): code for account_id, code in rows}


def _facts(
    db: Database, ids: list[str], currencies: dict[str, str | None]
) -> dict[str, ImportFacts]:
    placeholders = ", ".join("?" for _ in ids)
    loaded = db.execute(
        f"""
        {_LOADED_ROWS}
        SELECT import_id, account_id,
               MIN(transaction_date), MAX(transaction_date),
               LIST(DISTINCT currency) FILTER (currency IS NOT NULL),
               COUNT(*) FILTER (currency IS NULL)
        FROM loaded
        WHERE import_id IN ({placeholders})
        GROUP BY ALL
        """,  # TableRef constants and placeholders; values parameterized
        ids,
    ).fetchall()
    names = fetch_account_names(db, [str(row[1]) for row in loaded])
    accounts: dict[str, list[LoadedAccount]] = {}
    dates: dict[str, list[date]] = {}
    for import_id, account_id, first, last, codes, unstated in loaded:
        known: set[str] = set(codes or ())
        without: int | None = 0
        if unstated:
            if code := currencies.get(account_id):
                known.add(code)
            else:
                without = unstated if account_id in currencies else None
        accounts.setdefault(import_id, []).append(
            LoadedAccount(
                account_id=account_id,
                account_name=names.get(account_id, "Unnamed account"),
                currencies=tuple(sorted(known)),
                rows_without_currency=without,
            )
        )
        dates.setdefault(import_id, []).extend(d for d in (first, last) if d)

    logged = db.execute(
        f"""
        SELECT log.import_id, log.rows_rejected, log.rows_skipped_trailing,
               log.rejection_details, formats.name, formats.sign_convention
        FROM {IMPORT_LOG.full_name} AS log
        LEFT JOIN {PDF_FORMATS.full_name} AS formats
          ON log.source_type = 'pdf' AND log.format_source = 'saved'
         AND formats.name = log.format_name
        WHERE log.import_id IN ({placeholders})
        """,  # TableRef constants and placeholders; values parameterized
        ids,
    ).fetchall()
    return {
        import_id: ImportFacts(
            accounts=tuple(
                sorted(accounts.get(import_id, ()), key=lambda a: a.account_name)
            ),
            date_from=min(dates.get(import_id, ()), default=None),
            date_to=max(dates.get(import_id, ()), default=None),
            rows_rejected=rejected or 0,
            rejected_row_numbers=tuple(
                str(row["row_number"]) for row in json.loads(details or "[]")
            ),
            rows_skipped_trailing=trailing or 0,
            saved_pdf_format=pdf_format,
            saved_sign_convention=sign,
        )
        for import_id, rejected, trailing, details, pdf_format, sign in logged
    }
