"""Imported accounts that staging leaves out, and how to bring them back.

Staging projects an account only through its accepted ``app.account_links`` row,
so a source-native key can never stand in for ``account_id``. A raw account with
no link (an import that stopped between load and resolve, or an undone link) is
therefore absent from ``prep`` and ``core``. Absence is silent by nature; this
module is what makes it visible and names the command that repairs it.

SimpleFIN is not covered here: ``sync_completeness`` already reports its
unresolved accounts.
"""

from __future__ import annotations

import json
import logging
from itertools import batched
from pathlib import Path

import duckdb

from moneybin.database import Database
from moneybin.errors import RecoveryAction
from moneybin.services.withheld_notice import KeyedFile, Repair, WithheldAccounts
from moneybin.tables import (
    ACCOUNT_LINKS,
    GSHEET_CONNECTIONS,
    IMPORT_LOG,
    MANUAL_TRANSACTIONS,
    OFX_ACCOUNTS,
    OFX_BALANCES,
    OFX_TRANSACTIONS,
    PDF_BALANCES,
    PLAID_ACCOUNTS,
    PLAID_BALANCES,
    PLAID_INVESTMENT_HOLDINGS,
    PLAID_INVESTMENT_TRANSACTIONS,
    PLAID_TRANSACTIONS,
    TABULAR_ACCOUNTS,
    TABULAR_TRANSACTIONS,
    TableRef,
)
from moneybin.utils import slugify
from moneybin.utils.file import file_sha256

logger = logging.getLogger(__name__)

# (table, whether its rows are transactions the user would miss)
_LINKED_TABLES: tuple[tuple[TableRef, bool], ...] = (
    (OFX_ACCOUNTS, False),
    (OFX_BALANCES, False),
    (OFX_TRANSACTIONS, True),
    (TABULAR_ACCOUNTS, False),
    (TABULAR_TRANSACTIONS, True),
    (PDF_BALANCES, False),
    (PLAID_ACCOUNTS, False),
    (PLAID_BALANCES, False),
    (PLAID_TRANSACTIONS, True),
    (PLAID_INVESTMENT_HOLDINGS, False),
    (PLAID_INVESTMENT_TRANSACTIONS, True),
)
_FILES_PER_REPAIR = 25  # one command stays pasteable, one tool call within its list cap
_SHEETS_URL = "https://docs.google.com/spreadsheets/d"
_ARCHIVE_DIRS = ("processed", "failed", "pending")


def bound_account_owner(db: Database, bound_id: str) -> str | None:
    """The live account a Google Sheets connection's stored account id means.

    A connection made while its account was unlinked stored that account's source
    key. Matching the key against other sources' links would be a guess: two
    institutions can use one key, and the connection does not record which it
    meant. So only an id that is, or through a merge became, a linked account
    counts.
    """
    if db.execute(
        f"SELECT 1 FROM {ACCOUNT_LINKS.full_name} "  # TableRef constant
        "WHERE status = 'accepted' AND account_id = ? LIMIT 1",
        [bound_id],
    ).fetchone():
        return bound_id
    merged_into = db.execute(
        f"""
        SELECT DISTINCT live.account_id
        FROM {ACCOUNT_LINKS.full_name} AS moved
        JOIN {ACCOUNT_LINKS.full_name} AS live
          ON live.status = 'accepted' AND live.ref_kind = moved.ref_kind
         AND live.source_type = moved.source_type
         AND live.source_origin = moved.source_origin
         AND live.ref_value = moved.ref_value
        WHERE moved.status = 'reversed' AND moved.ref_kind = 'source_native'
          AND moved.account_id = ?
        """,  # TableRef constants, value parameterized
        [bound_id],
    ).fetchall()
    return str(merged_into[0][0]) if len(merged_into) == 1 else None


def unlinked_source_keys(db: Database) -> set[str]:
    """Source keys of raw accounts that no accepted link maps to an account."""
    union = " UNION ".join(
        f"SELECT source_type, source_origin, source_account_key FROM {table.full_name}"  # TableRef constants
        for table, _ in _LINKED_TABLES
    )
    return {
        str(row[0])
        for row in db.execute(
            f"""
            SELECT DISTINCT r.source_account_key FROM ({union}) AS r
            WHERE NOT EXISTS (
                SELECT 1 FROM {ACCOUNT_LINKS.full_name} AS l
                WHERE l.status = 'accepted' AND l.ref_kind = 'source_native'
                  AND l.source_type = r.source_type
                  AND l.source_origin = r.source_origin
                  AND l.ref_value = r.source_account_key
            )
            """  # TableRef constants
        ).fetchall()
    }


def withheld_accounts(db: Database) -> WithheldAccounts:
    """Find raw accounts with no accepted link, grouped by how to repair them."""
    union = " UNION ALL ".join(
        # Plaid is repaired by a pull, so no file path is read; its investment
        # tables have no source_file column.
        f"SELECT source_type, source_origin, source_account_key, "  # TableRef constants
        f"{'NULL' if table.name.startswith('plaid_') else 'source_file'} AS source_file, "
        f"{'1' if is_transaction else '0'} AS is_transaction FROM {table.full_name}"
        for table, is_transaction in _LINKED_TABLES
    )
    rows = db.execute(
        f"""
        SELECT r.source_type, r.source_origin, r.source_account_key, r.source_file,
               SUM(r.is_transaction)
        FROM ({union}) AS r
        WHERE NOT EXISTS (
            SELECT 1 FROM {ACCOUNT_LINKS.full_name} AS l
            WHERE l.status = 'accepted' AND l.ref_kind = 'source_native'
              AND l.source_type = r.source_type
              AND l.source_origin = r.source_origin
              AND l.ref_value = r.source_account_key
        )
        GROUP BY ALL
        ORDER BY r.source_type, r.source_file
        """  # TableRef constants
    ).fetchall()
    manual = db.execute(
        f"""
        SELECT COUNT(*) FROM {MANUAL_TRANSACTIONS.full_name} AS t
        WHERE NOT EXISTS (
            SELECT 1 FROM {ACCOUNT_LINKS.full_name} AS l
            WHERE l.account_id = t.account_id
               OR (l.status = 'accepted' AND l.ref_kind = 'source_native'
                   AND l.source_type = t.source_type
                   AND l.source_origin = t.source_origin
                   AND l.ref_value = t.account_id)
        )
        """  # TableRef constants
    ).fetchone()

    accounts: set[tuple[str, str | None, str]] = set()
    source_files: set[str] = set()
    connections: set[str] = set()
    unidentified: dict[str, str] = {}
    bound = {
        (str(row[0]), str(row[1])): f"{_SHEETS_URL}/{row[2]}/edit#gid={row[3]}"
        for row in db.execute(
            f"""
            SELECT connection_id, account_id, spreadsheet_id, sheet_gid
            FROM {GSHEET_CONNECTIONS.full_name} WHERE account_id IS NOT NULL
            """  # TableRef constant
        ).fetchall()
    }
    transactions = 0
    for source_type, origin, source_key, source_file, count in rows:
        accounts.add((source_type, origin, source_key))
        transactions += int(count)
        if source_type == "gsheet":
            url = bound.get((str(origin), str(source_key)))
            if url is not None and bound_account_owner(db, str(source_key)) is None:
                unidentified[str(origin)] = url
            else:
                connections.add(str(origin))
        elif source_type != "plaid":
            source_files.add(str(source_file))
    found: list[str] = []
    missing: list[str] = []
    keyed: list[KeyedFile] = []
    single = _single_account_batches(db, accounts)
    for source_file in sorted(source_files):
        try:
            current = _current_path(db, source_file)
        except OSError:  # a blocked folder must not fail the caller's refresh
            current = Path(source_file)
        changed = [
            KeyedFile(import_id, source_file, str(current) if current else None, named)
            for import_id, key, named in single.get(source_file, [])
            if current is None or not _plain_import_repeats(current, key)
        ]
        if changed:
            keyed.extend(changed)
        elif current is None:
            missing.append(source_file)
        else:
            found.append(str(current))
    repairs = [
        Repair(
            rationale=(
                "Import the file(s) again to link the accounts; stored rows are "
                "updated, not duplicated."
            ),
            command=("import", "files", *paths, "--force"),
            tool="import_files",
            arguments={"paths": list(paths), "force": True},
        )
        for paths in batched(dict.fromkeys(found), _FILES_PER_REPAIR)
    ]
    if any(row[0] == "plaid" for row in rows):
        repairs.append(
            Repair(
                rationale="Sync again to link the accounts your bank connection sent.",
                command=("sync", "pull"),
                tool="sync_pull",
            )
        )
    repairs.extend(
        Repair(
            rationale="Pull this sheet again to link its accounts.",
            command=("gsheet", "pull", connection_id),
            tool="gsheet_pull",
            arguments={"connection_id": connection_id},
        )
        for connection_id in sorted(connections)
    )
    return WithheldAccounts(
        account_count=len(accounts),
        transaction_count=transactions,
        manual_count=int(manual[0]) if manual else 0,
        missing_files=tuple(missing),
        unidentified_sheets=tuple(sorted(unidentified.items())),
        keyed_files=tuple(keyed),
        repairs=tuple(repairs),
    )


def _single_account_batches(
    db: Database, withheld: set[tuple[str, str | None, str]]
) -> dict[str, list[tuple[str, str, bool]]]:
    """Withheld one-account tabular and PDF batches: file -> (import, key, named).

    A file naming several accounts in a column repeats their keys when imported
    again. A one-account file's key comes from ``--new-account``, a column naming
    just that account, a pinned account's earlier key, or the file's name and bytes.
    """
    from moneybin.services.import_service import label_account_key

    batches: dict[str, list[tuple[str, str, bool]]] = {}
    for import_id, source_type, origin, source_file, key, names in db.execute(
        f"""
        SELECT r.import_id, ANY_VALUE(r.source_type), ANY_VALUE(r.source_origin),
               ANY_VALUE(r.source_file), ANY_VALUE(r.source_account_key),
               ANY_VALUE(log.account_names)
        FROM (
            SELECT import_id, source_type, source_origin, source_file, source_account_key
            FROM {TABULAR_ACCOUNTS.full_name}
            UNION
            SELECT import_id, source_type, source_origin, source_file, source_account_key
            FROM {TABULAR_TRANSACTIONS.full_name}
        ) AS r
        LEFT JOIN {IMPORT_LOG.full_name} AS log ON log.import_id = r.import_id
        WHERE r.source_type <> 'gsheet'
        GROUP BY r.import_id
        HAVING COUNT(DISTINCT r.source_account_key) = 1
        ORDER BY r.import_id
        """  # TableRef constants
    ).fetchall():
        if (source_type, origin, key) not in withheld:
            continue
        named = source_type != "pdf" and any(
            label_account_key(str(name)) == key for name in json.loads(names or "[]")
        )
        batches.setdefault(str(source_file), []).append((
            str(import_id),
            str(key),
            named,
        ))
    return batches


def _plain_import_repeats(path: Path, key: str) -> bool:
    """Whether importing ``path`` with no options gives its account ``key`` again."""
    from moneybin.services.import_service import bare_account_key

    try:
        if key.startswith("pdf_doc_"):
            return file_sha256(path).startswith(key.removeprefix("pdf_doc_"))
        return bare_account_key(path) == key
    except OSError:  # unreadable: judge by the key's shape, the import will say why
        return key.startswith(("pdf_doc_", f"{slugify(path.stem) or 'file'}-"))


def withheld_recovery_actions(held: WithheldAccounts) -> list[RecoveryAction]:
    """The repairs as executable doctor recovery actions.

    Each tool is spelled out because the recovery-action contract test reads
    tool and argument names from the source and checks them against the schemas.
    """
    actions: list[RecoveryAction] = []
    for repair in held.repairs:
        if repair.tool == "import_files":
            actions.append(
                RecoveryAction(
                    tool="import_files",
                    arguments={"paths": repair.arguments["paths"], "force": True},
                    rationale=repair.rationale,
                    confidence="suggested",
                    idempotent=True,
                )
            )
        elif repair.tool == "gsheet_pull":
            actions.append(
                RecoveryAction(
                    tool="gsheet_pull",
                    arguments={"connection_id": repair.arguments["connection_id"]},
                    rationale=repair.rationale,
                    confidence="suggested",
                    idempotent=True,
                )
            )
        else:
            actions.append(
                RecoveryAction(
                    tool="sync_pull",
                    arguments={},
                    rationale=repair.rationale,
                    confidence="suggested",
                    idempotent=True,
                )
            )
    return actions


def withheld_accounts_or_none(db: Database) -> WithheldAccounts:
    """The same read for surfaces whose own job must not fail on it."""
    try:
        return withheld_accounts(db)
    except duckdb.Error as exc:
        logger.debug(f"withheld account check unavailable: {type(exc).__name__}")
        return WithheldAccounts()


def _current_path(db: Database, source_file: str) -> Path | None:
    """Where an imported file is now, following the inbox's own archive moves.

    A file moved by the inbox is accepted only when its bytes match the digest
    recorded at import: statement names repeat month to month, and pointing at
    the wrong month would import it as a repair.
    """
    recorded = Path(source_file)
    if recorded.is_file():
        return recorded
    from moneybin.config import get_settings

    inbox = get_settings().profile_inbox_dir
    if not recorded.is_relative_to(inbox.resolve()) and not recorded.is_relative_to(
        inbox
    ):
        return None
    digests = {
        str(row[0])
        for row in db.execute(
            f"""
            SELECT DISTINCT file_sha256 FROM {IMPORT_LOG.full_name}
            WHERE source_file = ? AND file_sha256 IS NOT NULL
            """,  # TableRef constant
            [source_file],
        ).fetchall()
    }
    for directory in _ARCHIVE_DIRS:
        # Any name, not just the recorded one: the archive renames on collision.
        for candidate in sorted((inbox / directory).glob(f"*/*{recorded.suffix}")):
            if candidate.is_file() and file_sha256(candidate) in digests:
                return candidate
    return None
