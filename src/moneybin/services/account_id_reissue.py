"""Give a new id to every account whose id MoneyBin did not issue.

Profiles from before MB-333 can hold a source's account number as an
``account_id``, which every surface shows unmasked. Current imports cannot
create one; this one-time repair replaces the ones already stored. See
docs/specs/account-identity-resolution.md, "Replacing ids MoneyBin did not
issue".
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from moneybin.database import Database
from moneybin.metrics.registry import ACCOUNT_IDS_REISSUED_TOTAL
from moneybin.repositories.account_id_reissue_repo import (
    ACCOUNT_ID_COLUMNS,
    MANUAL_TABLES,
    AccountIdReissueRepo,
)
from moneybin.repositories.account_settings_repo import AccountSettingsRepo
from moneybin.services.account_links_service import (
    MERGE_CHANGE_STAMPS,
    plan_settings_reconciliation,
)
from moneybin.services.account_resolver import new_account_id
from moneybin.services.mutation_context import operation
from moneybin.services.withheld_accounts import (
    bound_account_owner,
    unlinked_source_keys,
)
from moneybin.tables import (
    ACCOUNT_LINKS,
    GSHEET_CONNECTIONS,
    MATCH_DECISIONS,
    USER_REPORTS,
)

logger = logging.getLogger(__name__)

_ISSUED = re.compile(r"(?=.*[a-f])[0-9a-f]{12}")
_DEMO = re.compile(r"SYN\d{8}")  # synthetic/engine.py; made up, never a real number


def is_issued_id(account_id: str) -> bool:
    """Whether an id has the form MoneyBin gives accounts, or is a demo one.

    Twelve digits are not accepted: an account number can look like that.
    """
    return bool(_ISSUED.fullmatch(account_id) or _DEMO.fullmatch(account_id))


@dataclass(frozen=True)
class ReissuePlan:
    """What happens to each id MoneyBin did not issue. Holds the ids; never log it."""

    #: Ids that get a new random one.
    renamed: frozenset[str] = frozenset()
    #: Ids left behind when a later import gave the same account a new id, with
    #: that account.
    folded: dict[str, str] = field(default_factory=dict[str, str])
    #: Ids whose account cannot be told yet.
    held: frozenset[str] = frozenset()
    #: Saved reports whose SQL spells out one of the ids being replaced.
    reports: tuple[str, ...] = ()

    @property
    def replaceable(self) -> int:
        """How many ids the repair would replace now."""
        return len(self.renamed) + len(self.folded)


@dataclass(frozen=True)
class ReissueResult:
    """Counts of what one reissue did."""

    replaced: int
    held: int
    assertions_dropped: int


class AccountIdReissueService:
    """Plan and apply the repair."""

    def __init__(self, db: Database, *, actor: str = "cli") -> None:
        """Bind the service to an open database."""
        self._db = db
        self._actor = actor
        self._repo = AccountIdReissueRepo(db)

    def plan(self) -> ReissuePlan:
        """Decide what each unissued id becomes, without writing."""
        manual = self._repo.distinct_ids([(t, "account_id") for t in MANUAL_TABLES])
        stored = self._repo.distinct_ids(ACCOUNT_ID_COLUMNS)
        suspects = {
            account_id
            for account_id in stored | (manual - self._aliased(manual - stored))
            if not is_issued_id(account_id)
        }
        if not suspects:
            return ReissuePlan()
        unlinked = unlinked_source_keys(self._db)
        renamed: set[str] = set()
        folded: dict[str, str] = {}
        held: set[str] = set()
        for account_id in suspects:
            owner = bound_account_owner(self._db, account_id)
            if owner is None:
                owners = self._owners_by_key(account_id)
                if account_id in unlinked or len(owners) > 1:
                    held.add(account_id)
                    continue
                if owners and not self._ever_linked(account_id):
                    if self._folds_cleanly(account_id, owners[0]):
                        folded[account_id] = owners[0]
                    else:
                        held.add(account_id)
                    continue
                if account_id in manual:
                    held.add(account_id)
                    continue
            if self._repo.lot_ids(account_id, account_id) is None:
                held.add(account_id)
            else:
                renamed.add(account_id)
        return ReissuePlan(
            renamed=frozenset(renamed),
            folded=folded,
            held=frozenset(held),
            reports=self._reports_naming(renamed | folded.keys()),
        )

    def apply(self) -> ReissueResult:
        """Replace every id the plan can, in one transaction.

        Plans again inside the transaction, so the write matches the database it
        runs on and not the one the person was shown.
        """
        with operation():
            self._db.begin()
            try:
                result = self._apply(self.plan())
            except BaseException:
                self._db.rollback()
                raise
            self._db.commit()
        ACCOUNT_IDS_REISSUED_TOTAL.labels(outcome="replaced").inc(result.replaced)
        ACCOUNT_IDS_REISSUED_TOTAL.labels(outcome="held").inc(result.held)
        logger.info(
            f"Replaced {result.replaced} account id(s) MoneyBin did not issue; "
            f"{result.held} left"
        )
        return result

    def _apply(self, plan: ReissuePlan) -> ReissueResult:
        if not plan.replaceable:
            return ReissueResult(0, len(plan.held), 0)
        new_ids = {account_id: new_account_id() for account_id in plan.renamed}
        # An owner can itself be getting a new id.
        for old, owner in plan.folded.items():
            new_ids[old] = new_ids.get(owner, owner)

        generations = self._repo.manual_generations()
        lot_ids: dict[str, str] = {}
        merged_away: set[str] = set()
        for old, new in new_ids.items():
            lot_ids |= self._repo.lot_ids(old, new) or {}
            if bound_account_owner(self._db, old) not in (None, old):
                merged_away.add(old)
        dropped = 0
        for old, owner in plan.folded.items():
            dropped += self._repo.fold(
                old,
                owner,
                settings=self._missing_settings(old, owner),
                actor=self._actor,
            )
        self._repo.replace_ids(new_ids)
        self._repo.replace_lot_ids(lot_ids)
        # After the ids are gone from app.account_links: the investment identity
        # model follows this link only for an id that is no longer an account's.
        for old, new in new_ids.items():
            self._repo.link_manual_rows(
                old, new, live=old not in merged_away, actor=self._actor
            )
            self._repo.link_pdf_rows(old, new, actor=self._actor)
        self._repo.carry_generations(generations, new_ids)
        result = ReissueResult(len(new_ids), len(plan.held), dropped)
        self._repo.record(
            {"replaced": result.replaced, "held": result.held}, actor=self._actor
        )
        return result

    def _aliased(self, manual_ids: set[str]) -> set[str]:
        """Hand-entered rows' ids that a link already translates."""
        return (
            {
                str(row[0])
                for row in self._db.execute(
                    f"SELECT DISTINCT ref_value FROM {ACCOUNT_LINKS.full_name} "  # TableRef constant
                    "WHERE ref_kind = 'source_native' AND source_type = 'manual'"
                ).fetchall()
            }
            & manual_ids
        )

    def _owners_by_key(self, account_id: str) -> list[str]:
        """Accounts that a source's key spelled like this id is linked to."""
        return [
            str(row[0])
            for row in self._db.execute(
                f"SELECT DISTINCT account_id FROM {ACCOUNT_LINKS.full_name} "  # TableRef constant
                "WHERE status = 'accepted' AND ref_kind = 'source_native' "
                "AND ref_value = ?",
                [account_id],
            ).fetchall()
        ]

    def _ever_linked(self, account_id: str) -> bool:
        return (
            self._db.execute(
                f"SELECT 1 FROM {ACCOUNT_LINKS.full_name} WHERE account_id = ? LIMIT 1",  # TableRef constant
                [account_id],
            ).fetchone()
            is not None
        )

    def _folds_cleanly(self, account_id: str, owner: str) -> bool:
        """Whether moving the id onto ``owner`` guesses nothing."""
        # A sheet does not record which source's key it was bound to, and a
        # transfer between the two would become one from an account to itself.
        blocked = self._db.execute(
            f"""
            SELECT 1 FROM {GSHEET_CONNECTIONS.full_name} WHERE account_id = $old
            UNION ALL
            SELECT 1 FROM {MATCH_DECISIONS.full_name}
            WHERE (account_id = $old AND account_id_b = $owner)
               OR (account_id = $owner AND account_id_b = $old)
            LIMIT 1
            """,  # TableRef constants, values parameterized
            {"old": account_id, "owner": owner},
        ).fetchone()
        return (
            blocked is None and self._repo.lot_ids(account_id, account_id) is not None
        )

    def _missing_settings(self, old_id: str, owner: str) -> dict[str, Any]:
        """Settings only the old id has, with the change stamps an edit would set."""
        settings = AccountSettingsRepo(self._db)
        plan = plan_settings_reconciliation(settings.load(old_id), settings.load(owner))
        values = {name: (plan.row or {})[name] for name in plan.moved}
        now = datetime.now(UTC)
        return values | {
            stamp: now for name, stamp in MERGE_CHANGE_STAMPS if name in values
        }

    def _reports_naming(self, ids: set[str]) -> tuple[str, ...]:
        rows = self._db.execute(
            f"SELECT name, query_sql FROM {USER_REPORTS.full_name} ORDER BY name"  # TableRef constant
        ).fetchall()
        return tuple(
            str(name) for name, sql in rows if any(f"'{i}'" in sql for i in ids)
        )
