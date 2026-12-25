"""Name accounts that have no stored name, once their attributes are known.

Every new account is named when it is created. This covers the ones that were
not: accounts from before ``app.account_names`` existed, and accounts whose
name an undo removed. See docs/specs/account-names.md → "Existing profiles".
"""

from __future__ import annotations

import logging
from typing import Any

from moneybin.database import Database
from moneybin.extractors.account_identity import first_account_name
from moneybin.repositories.account_name_reviews_repo import AccountNameReviewsRepo
from moneybin.repositories.account_names_repo import AccountNamesRepo
from moneybin.services.mutation_context import operation
from moneybin.tables import ACCOUNT_LINKS, ACCOUNT_NAMES, INT_ACCOUNTS_MERGED

logger = logging.getLogger(__name__)


def name_unnamed_accounts(db: Database, *, actor: str) -> int:
    """Give every materialized account without a current name one, oldest first.

    Returns how many were named. All in one transaction, so a failure leaves the
    accounts as they were for the next refresh to try again.
    """
    # Reads prep by license (Layer Rule 2, account-identity exception): core
    # publishes the finished name, not the source label a first name comes from.
    rows = db.execute(
        f"""
        SELECT
            a.account_id,
            a.account_label,
            a.institution_name,
            COALESCE(a.account_subtype, a.account_type) AS category
        FROM {INT_ACCOUNTS_MERGED.full_name} AS a
        LEFT JOIN {ACCOUNT_LINKS.full_name} AS l
          ON l.account_id = a.account_id
        WHERE a.account_id NOT IN (
            SELECT account_id FROM {ACCOUNT_NAMES.full_name} WHERE is_current
        )
        GROUP BY ALL
        ORDER BY MIN(l.decided_at) NULLS LAST, a.account_id
        """  # TableRef constants, no user input
    ).fetchall()
    if not rows:
        return 0
    # Its own operation: a settings change or an undo can start the transform that
    # leads here, and reversing that must not take these names away.
    with operation():
        _assign_names(db, rows, actor=actor)
    logger.info(f"Named {len(rows)} account(s) that had no stored name")
    return len(rows)


def _assign_names(db: Database, rows: list[tuple[Any, ...]], *, actor: str) -> None:
    names = AccountNamesRepo(db)
    reviews = AccountNameReviewsRepo(db)
    db.begin()
    try:
        for account_id, label, institution, category in rows:
            _, ask = names.assign_first(
                str(account_id),
                first_account_name(
                    source_label=label,
                    institution_name=institution,
                    category=category,
                ),
                actor=actor,
                in_outer_txn=True,
            )
            if ask:
                reviews.open(str(account_id), actor=actor, in_outer_txn=True)
        db.commit()
    except BaseException:
        db.rollback()
        raise
    reviews.refresh_pending_gauge()
