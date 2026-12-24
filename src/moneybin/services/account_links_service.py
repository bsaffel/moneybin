"""AccountLinksService — review-queue facade for ``app.account_link_decisions``.

Mirrors :mod:`moneybin.services.matching_service`: a thin service that composes
two Invariant-10 repos (``AccountLinksRepo`` and ``AccountLinkDecisionsRepo``)
and coordinates multi-write atomic operations using the same
``db.begin() / db.commit() / db.rollback()`` pattern.

``actor`` is the audit surface (``cli``/``mcp``); ``decided_by`` is the domain
column (``user``/``system``/``auto``). The caller supplies both.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Literal

import duckdb

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.investments.identity import manual_identity_sql
from moneybin.matching.reconciliation import record_account_merge_retirements
from moneybin.progress import ProgressEvent
from moneybin.repositories.account_link_decisions_repo import AccountLinkDecisionsRepo
from moneybin.repositories.account_links_repo import AccountLinksRepo
from moneybin.repositories.account_name_reviews_repo import AccountNameReviewsRepo
from moneybin.repositories.account_names_repo import AccountNamesRepo
from moneybin.repositories.account_settings_repo import AccountSettingsRepo
from moneybin.repositories.match_decisions_repo import MatchDecisionsRepo
from moneybin.services.account_resolution_types import (
    PendingLinkCandidate,
    PendingLinkGroup,
)
from moneybin.services.identity_confirmation import (
    AccountLedgerFacts,
    AccountMergeFacts,
)
from moneybin.services.ledger_overlap import (
    probe_ledger_overlap,
    probe_ledger_overlaps,
)
from moneybin.tables import (
    ACCOUNT_LINK_DECISIONS,
    ACCOUNT_LINKS,
    DIM_ACCOUNTS,
    FCT_TRANSACTIONS,
)
from moneybin.utils.parsing import signal_from_match_signals

if TYPE_CHECKING:
    from moneybin.orchestration.refresh import RefreshResult

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class AccountLinkAcceptImpact:
    """Stable identities and physical rows touched by an account merge.

    ``link_ids`` and ``decision_ids`` carry the rows themselves, not just how
    many there are, because a confirmation bound to counts cannot see a swap:
    one pending sibling resolved elsewhere while another arrives for the same
    provisional leaves every count intact and still changes which decision the
    write auto-rejects. Both are sorted so the comparison and the MCP grant
    digest are stable — the queries below carry no ORDER BY of their own.
    """

    provisional_account_id: str
    candidate_account_id: str
    blast_radius: dict[str, int]
    link_ids: tuple[str, ...]
    decision_ids: tuple[str, ...]
    lot_selection_disposal_ids: tuple[str, ...] = ()
    lot_selections_before: tuple[tuple[str, str, str], ...] = ()
    lot_selections_after: tuple[tuple[str, str, str], ...] = ()
    manual_identity: tuple[tuple[str | bool | None, ...], ...] = ()
    #: Settings fields the absorbed account fills in on the survivor, and the
    #: conflicting ones the survivor keeps. Names only, sorted: the binding must
    #: be deterministic and the prompt never needs the values.
    settings_moved: tuple[str, ...] = ()
    settings_kept: tuple[str, ...] = ()
    #: ``(account_id, updated_at ISO | None)`` for the absorbed and survivor
    #: settings rows, sorted. Bound but never rendered: a moved value can change
    #: while the moved/kept names stay identical, and every settings write
    #: restamps ``updated_at``, so this catches the edit the names cannot.
    settings_revision: tuple[tuple[str, str | None], ...] = ()
    #: Current names of the absorbed account and the survivor. Bound so the name
    #: the reviewer agreed to keep is the one the merge keeps.
    names: tuple[str | None, str | None] = (None, None)


#: Settings the surviving account inherits from the absorbed one when it has
#: none of its own. The survivor wins a conflict; the duplicate only fills gaps.
MERGED_SETTING_FIELDS = (
    "official_name",
    "last_four",
    "account_subtype",
    "account_type",
    "holder_category",
    "currency_code",
    "credit_limit",
    "default_cost_basis_method",
    "investment_source_type",
)

#: Settings a merge never moves: users archive or exclude a duplicate before
#: merging it, and carrying either flag over would hide or uncount the real
#: account. Listed so the row built for the survivor names every column once.
_UNMOVED_SETTING_DEFAULTS: dict[str, Any] = {
    "archived": False,
    "archived_at": None,
    "include_in_net_worth": True,
    "investment_source_type_changed_at": None,
    "archived_changed_at": None,
    "account_type_changed_at": None,
    "account_subtype_changed_at": None,
    "currency_code_changed_at": None,
    "default_cost_basis_method_changed_at": None,
}


#: Moved settings whose change time a merge stamps, as a direct edit would.
MERGE_CHANGE_STAMPS = (
    ("investment_source_type", "investment_source_type_changed_at"),
    ("account_type", "account_type_changed_at"),
    ("account_subtype", "account_subtype_changed_at"),
    ("currency_code", "currency_code_changed_at"),
    ("default_cost_basis_method", "default_cost_basis_method_changed_at"),
)


@dataclass(frozen=True)
class SettingsReconciliation:
    """What an account merge does to ``app.account_settings`` (survivor wins)."""

    moved: tuple[str, ...] = ()
    kept: tuple[str, ...] = ()
    #: The full row to write for the survivor; meaningful only when ``moved``.
    row: Mapping[str, Any] | None = None


def _has_setting(value: object) -> bool:
    return value is not None and not (isinstance(value, str) and not value.strip())


def plan_settings_reconciliation(
    absorbed: Mapping[str, Any] | None, survivor: Mapping[str, Any] | None
) -> SettingsReconciliation:
    """Pure plan shared by the confirmation preview and the merge write.

    A field moves when only the absorbed account has a value, is kept when both
    have different values, and is left alone otherwise.
    """
    if not absorbed:
        return SettingsReconciliation()
    base = survivor or {}
    moved: list[str] = []
    kept: list[str] = []
    row: dict[str, Any] = {**_UNMOVED_SETTING_DEFAULTS, **base}
    for field_name in MERGED_SETTING_FIELDS:
        theirs, ours = absorbed.get(field_name), base.get(field_name)
        if not _has_setting(theirs) or theirs == ours:
            continue
        if _has_setting(ours):
            kept.append(field_name)
        else:
            moved.append(field_name)
            row[field_name] = theirs
    return SettingsReconciliation(
        moved=tuple(sorted(moved)), kept=tuple(sorted(kept)), row=row
    )


def _resolve_account_name(db: Database, account_id: str) -> str:
    """Return the account's current name; empty string when it has none.

    Thin alias that localizes the sole ``account_resolver`` seam to one place
    rather than scattering the import across call sites.
    """
    # Function-local for the same reason as run() below: a module-level import
    # of account_resolver cycles (AccountResolver <- AccountLinkDecisionsRepo
    # <- AccountLinksService).
    from moneybin.services.account_resolver import fetch_account_name

    return fetch_account_name(db, account_id)


def _resolve_account_names(db: Database, account_ids: Iterable[str]) -> dict[str, str]:
    """Batched twin of ``_resolve_account_name``."""
    from moneybin.services.account_resolver import fetch_account_names

    return fetch_account_names(db, account_ids)


class AccountLinksService:
    """Review-queue facade over ``app.account_link_decisions`` + ``app.account_links``.

    Composes ``AccountLinkDecisionsRepo`` and ``AccountLinksRepo`` for all
    mutations (Invariant 10). Multi-step atomic operations use
    ``db.begin()`` / ``db.commit()`` / ``db.rollback()`` with each repo method
    called via ``in_outer_txn=True`` — the same pattern as
    :class:`~moneybin.services.matching_service.MatchingService.set_status`.
    """

    def __init__(self, db: Database, *, actor: str = "cli") -> None:
        """Initialize with a Database and the audit surface actor."""
        self._db = db
        self._actor = actor
        self._links = AccountLinksRepo(db)
        self._decisions = AccountLinkDecisionsRepo(db)
        self._settings = AccountSettingsRepo(db)
        self._names = AccountNamesRepo(db)
        self._name_reviews = AccountNameReviewsRepo(db)
        # Accepted transfers the account collapse retired inside set()'s
        # transaction, waiting for rematch_after_merge to disclose them. The
        # retirement has to happen before the commit (the FK invariant), the
        # disclosure is assembled after it, and on the batched path those are
        # two separate calls on this instance — so the count travels here.
        # set() folds in only what survived its writes and rematch_after_merge
        # reads-and-resets, so neither a failed accept nor a second merge can
        # disclose a retirement twice.
        self._transfers_retired_by_collapse = 0

    # ------------------------------------------------------------------
    # Read-only methods
    # ------------------------------------------------------------------

    def count_pending(self) -> int:
        """Number of DISTINCT provisional accounts with pending, non-reversed decisions.

        The review *unit* is the provisional account, not the raw decision row —
        one provisional with two candidate proposals counts as one item, not two.
        Returns 0 when the table does not yet exist.
        """
        try:
            row = self._db.execute(
                f"""
                SELECT COUNT(DISTINCT provisional_account_id)
                FROM {ACCOUNT_LINK_DECISIONS.full_name}
                WHERE status = 'pending' AND reversed_at IS NULL
                """,  # TableRef constant, no user values
            ).fetchone()
            return int(row[0]) if row else 0
        except duckdb.CatalogException:
            return 0

    def pending(
        self,
        *,
        limit: int | None = None,
        decision_id: str | None = None,
        progress: Callable[[ProgressEvent], None] | None = None,
    ) -> list[PendingLinkGroup]:
        """Return pending decisions grouped by provisional account.

        ``limit`` selects complete groups; ``decision_id`` selects its full group.

        Reads ``AccountLinkDecisionsRepo.list_pending()`` (already ordered
        ``provisional_account_id, decision_id``) and groups into
        ``PendingLinkGroup`` structs. Display names are resolved from
        ``core.dim_accounts``; empty string when the row is absent or the
        table is not yet materialized (``CatalogException`` guard).
        Read-only — no audit emitted.
        """
        rows = (
            self._decisions.list_pending()
            if limit is None and decision_id is None
            else self._decisions.list_pending_groups(
                group_columns=("provisional_account_id",),
                item_id_columns=("provisional_account_id",),
                limit=limit,
                decision_id=decision_id,
            )
        )
        if not rows:
            return []

        # list_pending() orders by provisional_account_id, decision_id — group in order.
        groups: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            pid = row["provisional_account_id"]
            groups.setdefault(pid, []).append(row)

        if progress is not None:
            progress(ProgressEvent("Measuring ledger overlap"))
        # One read per question rather than per candidate: the per-candidate
        # probes re-read the transactions fact twice each.
        pairs = [
            (provisional_id, d["candidate_account_id"])
            for provisional_id, decisions in groups.items()
            for d in decisions
        ]
        overlaps = dict(zip(pairs, probe_ledger_overlaps(self._db, pairs), strict=True))
        names = _resolve_account_names(
            self._db, {account for pair in pairs for account in pair}
        )
        sizes = self._ledger_sizes(groups)

        result: list[PendingLinkGroup] = []
        for provisional_id, decisions in groups.items():
            candidates = tuple(
                PendingLinkCandidate(
                    decision_id=d["decision_id"],
                    candidate_account_id=d["candidate_account_id"],
                    candidate_account_name=names.get(d["candidate_account_id"], ""),
                    # match_signals is already decoded by list_pending(); cast for pyright.
                    signal=signal_from_match_signals(d["match_signals"]),
                    overlap=overlaps[(provisional_id, d["candidate_account_id"])],
                )
                for d in decisions
            )
            result.append(
                PendingLinkGroup(
                    provisional_account_id=provisional_id,
                    provisional_account_name=names.get(provisional_id, ""),
                    candidates=candidates,
                    transactions=sizes.get(provisional_id, 0),
                )
            )
        return result

    def _ledger_sizes(self, account_ids: Iterable[str]) -> dict[str, int]:
        """Transactions held per account; absent when none or core is not materialized."""
        ids = sorted(set(account_ids))
        if not ids:
            return {}
        placeholders = ", ".join("?" * len(ids))
        try:
            rows = self._db.execute(
                f"SELECT account_id, COUNT(*) FROM {FCT_TRANSACTIONS.full_name} "  # TableRef constant + parameterized values
                f"WHERE account_id IN ({placeholders}) GROUP BY account_id",
                ids,
            ).fetchall()
        except duckdb.CatalogException:
            return {}
        return {str(row[0]): int(row[1]) for row in rows}

    def ledger_facts(self, account_id: str) -> AccountLedgerFacts:
        """Describe one account in the terms that tell it apart from its twin.

        The masked last four is carried but never *labels* a side: the
        institution+last-four signal fires because both sides state the same
        one, so a description keyed to it renders both halves of a split account
        identically. It travels as evidence instead — agreement is the reason
        the proposal exists and disagreement argues against it, and the prompt
        used to show neither.
        """
        subtype: str | None = None
        currency: str | None = None
        last_four: str | None = None
        try:
            row = self._db.execute(
                f"""
                SELECT account_subtype, account_type, currency_code, last_four
                FROM {DIM_ACCOUNTS.full_name} WHERE account_id = ?
                """,  # TableRef constant + parameterized value
                [account_id],
            ).fetchone()
        except duckdb.CatalogException:
            row = None
        if row is not None:
            # Subtype before type, the way dim_accounts derives its own
            # account_name: "checking" reads to a human where the canonical
            # "depository" does not.
            subtype = str(row[0]) if row[0] else (str(row[1]) if row[1] else None)
            currency = str(row[2]) if row[2] else None
            last_four = str(row[3]) if row[3] else None
        try:
            ledger = self._db.execute(
                f"""
                SELECT
                    COUNT(*),
                    MIN(transaction_date),
                    MAX(transaction_date),
                    LIST(DISTINCT source_type)
                FROM {FCT_TRANSACTIONS.full_name} WHERE account_id = ?
                """,  # TableRef constant + parameterized value
                [account_id],
            ).fetchone()
        except duckdb.CatalogException:
            ledger = None
        count, first_date, last_date, sources = ledger or (0, None, None, None)
        source_list: list[Any] = list(sources) if sources else []
        return AccountLedgerFacts(
            account_id=account_id,
            account_name=_resolve_account_name(self._db, account_id),
            # Sorted because LIST() carries no order of its own, and the label it
            # feeds is compared against the other side's.
            source_types=tuple(sorted(str(s) for s in source_list if s)),
            subtype=subtype,
            currency_code=currency,
            transactions=int(count),
            first_date=first_date,
            last_date=last_date,
            last_four=last_four,
        )

    def merge_facts(
        self,
        *,
        absorbed_account_id: str,
        survivor_account_id: str,
        keep_name: Literal["survivor", "absorbed"] = "survivor",
    ) -> AccountMergeFacts:
        """Everything the merge prompt renders: both sides plus the ledger evidence.

        Keyed on two account ids rather than a decision id so the CLI prompt, the
        single-decision MCP tool, and the identity batch all reach the same
        sentence through one call — three renderings of one merge was the
        coherence failure this replaces.
        """
        settings = self.plan_settings(absorbed_account_id, survivor_account_id)
        return AccountMergeFacts(
            absorbed=self.ledger_facts(absorbed_account_id),
            survivor=self.ledger_facts(survivor_account_id),
            overlap=probe_ledger_overlap(
                self._db,
                account_id=absorbed_account_id,
                against_account_id=survivor_account_id,
            ),
            settings_moved=settings.moved,
            settings_kept=settings.kept,
            keep_name=keep_name,
        )

    def settings_revision(
        self, absorbed_account_id: str, survivor_account_id: str
    ) -> tuple[tuple[str, str | None], ...]:
        """Stored ``updated_at`` of both settings rows, sorted by account id.

        Reads the stored rows, never a batch's in-flight survivor image.
        """
        revision: list[tuple[str, str | None]] = []
        for account_id in sorted({absorbed_account_id, survivor_account_id}):
            row = self._settings.load(account_id)
            stamp = row.get("updated_at") if row else None
            revision.append((account_id, None if stamp is None else stamp.isoformat()))
        return tuple(revision)

    def plan_settings(
        self,
        absorbed_account_id: str,
        survivor_account_id: str,
        *,
        survivor_row: Mapping[str, Any] | None = None,
    ) -> SettingsReconciliation:
        """Read both settings rows and plan the reconciliation (read-only).

        ``survivor_row`` stands in for the survivor's stored row when an earlier
        merge in the same batch has already filled it, so a later plan sees what
        execution will see.
        """
        return plan_settings_reconciliation(
            self._settings.load(absorbed_account_id),
            survivor_row
            if survivor_row is not None
            else self._settings.load(survivor_account_id),
        )

    def _frozen_names(
        self, rows: Sequence[tuple[str, str, str]]
    ) -> dict[str, tuple[str, str]]:
        """Read both account names for each ``(decision, provisional, candidate)``.

        Called while deciding, because that is the last moment the provisional
        has a name of its own: accepting moves its names to the survivor. An
        account with no name freezes as ``""``.
        """
        names = _resolve_account_names(
            self._db,
            [
                account_id
                for _, provisional, candidate in rows
                for account_id in (provisional, candidate)
            ],
        )
        return {
            decision_id: (names.get(provisional, ""), names.get(candidate, ""))
            for decision_id, provisional, candidate in rows
        }

    def history(self, *, limit: int | None = 50) -> list[dict[str, Any]]:
        """All decisions (any status) newest-first by ``decided_at``. Read-only.

        Mirrors ``MatchingService.get_log``. Delegates to the repo (raw SQL +
        decode live in the repo layer); empty list when the table is absent.

        Each row carries both accounts' display names. A decided row reads the
        pair frozen onto it when the decision was made — the only names that
        survive an accepted merge, which moves the provisional account's names to
        the survivor. Rows that were never frozen resolve live, through the same
        resolver ``pending()`` uses.
        """
        rows = self._decisions.history(limit=limit)
        # NULL and "" are different answers, and only NULL may be re-resolved.
        # NULL means the row never reached a freezing point (pending, or written
        # before V051). "" means the account had no name when it was decided.
        unfrozen = [
            row[f"{key}_account_id"]
            for row in rows
            for key in ("provisional", "candidate")
            if row.get(f"{key}_account_name") is None and row.get(f"{key}_account_id")
        ]
        live = _resolve_account_names(self._db, unfrozen) if unfrozen else {}
        for row in rows:
            for key in ("provisional", "candidate"):
                if row.get(f"{key}_account_name") is None:
                    row[f"{key}_account_name"] = live.get(
                        row.get(f"{key}_account_id", ""), ""
                    )
        return rows

    def decision_by_id(self, decision_id: str) -> dict[str, Any] | None:
        """Return one exact decision row by ID."""
        return self._decisions.fetch_by_id(decision_id)

    def accept_impact(
        self,
        decision_id: str,
        *,
        target_account_id: str,
    ) -> AccountLinkAcceptImpact:
        """Preview stable identities and rows the account merge will mutate."""
        decision = self._fetch_decision(decision_id)
        if decision is None or decision["status"] != "pending":
            raise UserError(
                f"No pending account-link decision {decision_id!r}.",
                code=error_codes.MUTATION_NOTHING_TO_DO,
            )
        if target_account_id != decision["candidate_account_id"]:
            raise UserError(
                "target_account_id does not match the candidate named in "
                f"decision {decision_id!r}; pass the decision's own "
                "candidate_account_id as a confirming safety check.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        provisional_id = str(decision["provisional_account_id"])
        from moneybin.investments.identity_preflight import plan_account_lot_selections
        from moneybin.repositories.lot_selections_repo import LotSelectionsRepo

        selection_plan = plan_account_lot_selections(
            self._db, provisional_id, target_account_id
        )
        links = self._db.execute(
            f"""
            SELECT link_id, ref_kind FROM {ACCOUNT_LINKS.full_name}
            WHERE account_id = ? AND status = 'accepted'
            """,  # TableRef constant + parameterized value
            [provisional_id],
        ).fetchall()
        if not any(ref_kind == "source_native" for _, ref_kind in links):
            raise UserError(
                f"Cannot apply merge for decision {decision_id!r}: the "
                "provisional account has no source_native mapping to re-point "
                "onto the candidate.",
                code=error_codes.MUTATION_CONSTRAINT_VIOLATION,
            )
        sibling_rows = self._db.execute(
            f"""
            SELECT decision_id FROM {ACCOUNT_LINK_DECISIONS.full_name}
            WHERE (provisional_account_id = ? OR candidate_account_id = ?)
              AND decision_id != ?
              AND status = 'pending'
              AND reversed_at IS NULL
            """,  # TableRef constant + parameterized values
            [provisional_id, provisional_id, decision_id],
        ).fetchall()
        # Mirrors set()'s own two queries exactly: every accepted link is
        # repointed, and the named decision plus every pending sibling changes
        # status. Sorted because neither query orders its rows.
        link_ids = tuple(sorted(str(link_id) for link_id, _ in links))
        decision_ids = tuple(
            sorted([decision_id, *(str(sid) for (sid,) in sibling_rows)])
        )
        selections_repo = LotSelectionsRepo(self._db)
        selections_before = tuple(
            (disposal, lot, str(quantity))
            for disposal in sorted(selection_plan)
            for lot, quantity in selections_repo.list_for_disposal(disposal)
        )
        selections_after = tuple(
            (disposal, lot, str(quantity))
            for disposal, selections in sorted(selection_plan.items())
            for lot, quantity in sorted(selections)
        )
        manual_identity = self._db.execute(
            f"""
            SELECT * FROM ({manual_identity_sql()}) AS i
            WHERE account_id IN (?, ?) ORDER BY source_transaction_id
            """,  # canonical repository identity query and parameterized accounts
            [provisional_id, target_account_id],
        ).fetchall()
        settings = self.plan_settings(provisional_id, target_account_id)
        return AccountLinkAcceptImpact(
            provisional_account_id=provisional_id,
            candidate_account_id=str(decision["candidate_account_id"]),
            blast_radius={
                "accounts": 2,
                "account_links": len(link_ids),
                "account_link_decisions": len(decision_ids),
                **(
                    {"lot_selections": len(selections_before)} if selection_plan else {}
                ),
            },
            link_ids=link_ids,
            decision_ids=decision_ids,
            lot_selection_disposal_ids=tuple(sorted(selection_plan)),
            lot_selections_before=selections_before,
            lot_selections_after=selections_after,
            manual_identity=tuple(manual_identity),
            settings_moved=settings.moved,
            settings_kept=settings.kept,
            settings_revision=self.settings_revision(provisional_id, target_account_id),
            names=(
                self._names.current_name(provisional_id),
                self._names.current_name(target_account_id),
            ),
        )

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _fetch_decision(self, decision_id: str) -> dict[str, Any] | None:
        """Read one decision row by id. Returns None when not found."""
        return self._decisions.fetch_by_id(decision_id)

    # ------------------------------------------------------------------
    # Mutations
    # ------------------------------------------------------------------

    def run(self, *, decided_by: str = "auto") -> int:
        """Backfill pending link proposals for all accounts in core.dim_accounts.

        For each account in core.dim_accounts, calls
        ``AccountResolver.propose_existing`` to find weak-signal candidates
        (institution+last4 or name fuzzy-match), then writes a ``pending``
        ``app.account_link_decisions`` row for each new unordered pair.

        Dedup rules (skips a candidate if either holds):
        - A decision already exists for that pair in either direction (any status).
        - The same unordered pair was already written in this run.

        Returns the count of new ``pending`` decisions written. Returns 0 when
        ``core.dim_accounts`` is not yet materialized.
        """
        # Import here to avoid a circular-import at module level
        # (AccountResolver ← AccountLinkDecisionsRepo ← AccountLinksService would cycle).
        from moneybin.services.account_resolver import (
            AccountResolver,
            refresh_account_link_pending_gauge,
        )

        resolver = AccountResolver(self._db, actor=self._actor)
        try:
            account_ids = [
                str(r[0])
                for r in self._db.execute(
                    f"SELECT account_id FROM {DIM_ACCOUNTS.full_name}",  # TableRef constant
                ).fetchall()
            ]
        except duckdb.CatalogException:
            logger.debug("core.dim_accounts unavailable in run(); returning 0")
            return 0

        # Only a provisional with an accepted source_native link can be merged
        # (set() re-points that link; without it the merge can't collapse data
        # and set() refuses it). Don't write backfill proposals that would
        # dead-end at the merge step — they'd only be resolvable as standalone.
        mergeable = {
            str(r[0])
            for r in self._db.execute(
                f"SELECT DISTINCT account_id FROM {ACCOUNT_LINKS.full_name} "  # TableRef constant
                "WHERE ref_kind = 'source_native' AND status = 'accepted'",
            ).fetchall()
        }

        new_count = 0
        # Track unordered pairs written this run to avoid A→B + B→A double-writes.
        seen_pairs: set[frozenset[str]] = set()

        self._db.begin()
        try:
            for account_id in account_ids:
                if account_id not in mergeable:
                    continue
                proposal = resolver.propose_existing(account_id)
                if proposal is None:
                    continue
                for candidate in proposal.candidates:
                    pair: frozenset[str] = frozenset({account_id, candidate.account_id})
                    if pair in seen_pairs:
                        continue
                    # Skip if any decision (any status, either direction) already covers this pair.
                    existing = self._db.execute(
                        f"""
                        SELECT 1 FROM {ACCOUNT_LINK_DECISIONS.full_name}
                        WHERE (provisional_account_id = ? AND candidate_account_id = ?)
                           OR (provisional_account_id = ? AND candidate_account_id = ?)
                        LIMIT 1
                        """,  # TableRef constant + parameterized values
                        [
                            account_id,
                            candidate.account_id,
                            candidate.account_id,
                            account_id,
                        ],
                    ).fetchone()
                    seen_pairs.add(pair)
                    if existing is not None:
                        continue
                    decision_id = uuid.uuid4().hex[:12]
                    self._decisions.insert(
                        decision_id=decision_id,
                        provisional_account_id=account_id,
                        candidate_account_id=candidate.account_id,
                        confidence_score=candidate.confidence,
                        # value = matched candidate's account_name (schema intent:
                        # "which weak signal fired + its value"), mirroring import-time.
                        # Internal field; the queue surfaces signal/account_name, not this.
                        match_signals={
                            "signal": candidate.signal,
                            "value": candidate.account_name,
                        },
                        decided_by=decided_by,
                        actor=self._actor,
                        status="pending",
                        in_outer_txn=True,
                    )
                    new_count += 1
            self._db.commit()
        except BaseException:
            self._db.rollback()
            raise

        refresh_account_link_pending_gauge(self._db)
        logger.info(f"Account-link backfill wrote {new_count} new pending decisions")
        return new_count

    def propose_pair(
        self,
        account_id: str,
        candidate_account_id: str,
        *,
        decided_by: str = "user",
    ) -> str:
        """Queue a merge proposal for two accounts a caller names directly.

        The escape hatch for a twin no signal reaches — different last four,
        different institution, no shared name, nothing in common but a person
        knowing it is one account. Without it, surfacing a missed pair takes a
        resolver change, which puts it out of reach of every surface.

        Writes one ``pending`` decision under signal ``manual`` and merges
        nothing: the pair clears the same confirmation gate as a proposal the
        resolver found. ``confidence_score`` stays NULL — nothing was measured,
        and a number here would rank a bare assertion against real evidence.

        Argument order sets which account is absorbed, but only an account
        holding an accepted ``source_native`` link can be: :meth:`set` re-points
        that link, and without one the merge cannot collapse the data. The pair
        is flipped when only the second side qualifies, rather than queued as a
        decision that dead-ends at accept.

        Raises ``UserError`` when both ids name one account
        (MUTATION_INVALID_INPUT), either names no account this database knows —
        ``AccountResolver.knows_account_id``, which reads the links table, so a
        just-imported account is nameable before the next transform
        (MUTATION_NOT_FOUND) — a pending or accepted decision already
        covers the pair, or neither side can be absorbed (both
        MUTATION_CONSTRAINT_VIOLATION). A *rejected* pair is re-proposable: a
        past answer is not a permanent veto, and a reject is the cheapest
        decision to make by mistake.
        """
        from moneybin.services.account_resolver import (
            AccountResolver,
            refresh_account_link_pending_gauge,
        )

        if account_id == candidate_account_id:
            raise UserError(
                "Both ids name the same account; a link needs two different accounts.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )

        pair = [account_id, candidate_account_id]
        # Via the resolver, not the dim: a freshly imported duplicate has a link
        # before it reaches the dim, and a merged-away account leaves the dim
        # only at the next transform.
        resolver = AccountResolver(self._db, actor=self._actor)
        missing = [a for a in pair if not resolver.knows_account_id(a)]
        if missing:
            # The ids ride the hint: the CLI logs ``message`` to a file, and an
            # unresolved id can be an institution's account number.
            raise UserError(
                f"No account in this database for {len(missing)} of the ids given.",
                code=error_codes.MUTATION_NOT_FOUND,
                hint=f"Not found: {', '.join(repr(m) for m in missing)}.",
            )

        # A rejected or reversed decision does not block: those are past answers.
        existing = self._db.execute(
            f"""
            SELECT decision_id, status FROM {ACCOUNT_LINK_DECISIONS.full_name}
            WHERE ((provisional_account_id = ? AND candidate_account_id = ?)
                OR (provisional_account_id = ? AND candidate_account_id = ?))
              AND status IN ('pending', 'accepted')
            LIMIT 1
            """,  # TableRef constant + parameterized values
            [account_id, candidate_account_id, candidate_account_id, account_id],
        ).fetchone()
        if existing is not None:
            raise UserError(
                f"Decision {existing[0]!r} already covers this pair and is "
                f"{existing[1]}; nothing to propose.",
                code=error_codes.MUTATION_CONSTRAINT_VIOLATION,
            )

        mergeable = {
            str(r[0])
            for r in self._db.execute(
                f"SELECT DISTINCT account_id FROM {ACCOUNT_LINKS.full_name} "  # TableRef constant + parameterized values
                "WHERE ref_kind = 'source_native' AND status = 'accepted' "
                "AND account_id IN (?, ?)",
                pair,
            ).fetchall()
        }
        if account_id in mergeable:
            absorbed, survivor = account_id, candidate_account_id
        elif candidate_account_id in mergeable:
            absorbed, survivor = candidate_account_id, account_id
        else:
            raise UserError(
                "Neither account holds an accepted source_native link, so a "
                "merge would have nothing to re-point and could not collapse "
                "either ledger. Import at least one of them from a source first.",
                code=error_codes.MUTATION_CONSTRAINT_VIOLATION,
            )

        decision_id = uuid.uuid4().hex[:12]
        self._decisions.insert(
            decision_id=decision_id,
            provisional_account_id=absorbed,
            candidate_account_id=survivor,
            confidence_score=None,
            match_signals={
                "signal": "manual",
                "value": _resolve_account_name(self._db, survivor),
            },
            decided_by=decided_by,
            actor=self._actor,
            status="pending",
        )
        refresh_account_link_pending_gauge(self._db)
        logger.info(f"Queued manual account-link proposal {decision_id} for review")
        return decision_id

    def record_committed_outer_decisions(self) -> None:
        """Refresh metrics after an enclosing transaction commits."""
        from moneybin.services.account_resolver import (
            refresh_account_link_pending_gauge,
        )

        refresh_account_link_pending_gauge(self._db)

    def set(  # mirrors the existing set_status verb shape; "set" is the surface verb
        self,
        decision_id: str,
        *,
        target_account_id: str | None,
        decided_by: str = "user",
        keep_name: Literal["survivor", "absorbed"] = "survivor",
        verify_accept: Callable[[AccountLinkAcceptImpact], None] | None = None,
        in_outer_txn: bool = False,
    ) -> RefreshResult | None:
        """Accept (merge) or standalone-reject a pending link decision atomically.

        Returns the post-merge re-match outcome (see :meth:`rematch_after_merge`)
        so the caller can report what that pass found — it may have auto-merged
        without asking. ``None`` when no pass ran: a standalone reject repoints
        nothing, and under ``in_outer_txn`` the batched caller owns the trigger.

        ``target_account_id`` is not None (accept → merge):
          1. Validates the arg matches the decision's own ``candidate_account_id``.
          2. Re-points every accepted ``source_native`` link for the provisional
             account onto ``target_account_id`` via ``AccountLinksRepo.repoint``.
          3. Marks the named decision ``accepted``.
          4. Auto-rejects every other pending, non-reversed decision for the
             same provisional account.
          5. Moves the provisional account's names to the survivor, which keeps
             its own current name unless ``keep_name`` is ``"absorbed"``.

        ``target_account_id`` is None (standalone):
          Rejects every pending, non-reversed decision for the provisional
          account. No repoint — the provisional stays its own canonical account.

        All writes run inside one ``db.begin()`` / ``db.commit()`` transaction
        (matching :meth:`MatchingService.set_status`). Each repo method is
        called with ``in_outer_txn=True`` so it joins the enclosing transaction
        instead of opening a nested one.

        Raises ``UserError`` when:
        - ``decision_id`` is not found (MUTATION_NOT_FOUND).
        - The decision is not in ``pending`` status (MUTATION_CONSTRAINT_VIOLATION).
        - ``target_account_id`` does not match the decision's ``candidate_account_id``
          (MUTATION_INVALID_INPUT).
        - The candidate has no accepted link, so it is no account MoneyBin still
          uses (MUTATION_CONSTRAINT_VIOLATION). It can still be rejected.
        """
        collapsed = 0
        if not in_outer_txn:
            self._db.begin()
        try:
            from moneybin.investments.dependency_publication import (
                dependency_publication,
                record_equivalence,
            )

            with dependency_publication(self._db):
                decision = self._fetch_decision(decision_id)
                if decision is None:
                    raise UserError(
                        f"No account-link decision found for id {decision_id!r}.",
                        code=error_codes.MUTATION_NOT_FOUND,
                    )
                if decision["status"] != "pending":
                    raise UserError(
                        f"Decision {decision_id!r} is {decision['status']!r}, not pending.",
                        code=error_codes.MUTATION_CONSTRAINT_VIOLATION,
                    )

                provisional_id = decision["provisional_account_id"]

                if target_account_id is not None:
                    # Accept path: validate confirming arg then repoint + accept + auto-reject.
                    if target_account_id != decision["candidate_account_id"]:
                        raise UserError(
                            "target_account_id does not match the candidate named in "
                            f"decision {decision_id!r}; pass the decision's own "
                            "candidate_account_id as a confirming safety check.",
                            code=error_codes.MUTATION_INVALID_INPUT,
                        )
                    # An old proposal can name an id that is no longer, or never
                    # was, an account: a source's account number, or an account
                    # since merged away. Merging would write a link onto it.
                    from moneybin.services.account_resolver import AccountResolver

                    if not AccountResolver(self._db).knows_account_id(
                        target_account_id
                    ):
                        raise UserError(
                            f"Cannot apply merge for decision {decision_id!r}: the "
                            "account it would merge into is not linked to any "
                            "imported data.",
                            code=error_codes.MUTATION_CONSTRAINT_VIOLATION,
                            hint="Reject this proposal. If the two are one account, "
                            "'moneybin accounts links run' proposes the merge again.",
                        )
                    # Re-point ALL accepted links for the provisional onto the
                    # candidate — not only source_native (the staging-JOIN key) but
                    # also strong refs (persistent_token / full_number, used for
                    # adoption lookups). Leaving a strong ref on the merged-away
                    # provisional would later mis-adopt a source carrying the same
                    # token/number onto the dead id instead of the candidate.
                    from moneybin.investments.identity_preflight import (
                        plan_account_lot_selections,
                    )
                    from moneybin.repositories.lot_selections_repo import (
                        LotSelectionsRepo,
                    )

                    selection_plan = plan_account_lot_selections(
                        self._db,
                        provisional_id,
                        target_account_id,
                    )
                    links = self._db.execute(
                        f"""
                        SELECT link_id, ref_kind FROM {ACCOUNT_LINKS.full_name}
                        WHERE account_id = ? AND status = 'accepted'
                        """,  # TableRef constant + parameterized values
                        [provisional_id],
                    ).fetchall()
                    if not any(ref_kind == "source_native" for _, ref_kind in links):
                        # No source_native mapping to re-point means the merge can't
                        # take effect: the staging JOIN translates raw rows via
                        # source_native links, so accepting here would record a
                        # "paper merge" that never collapses the data. Refuse (rolls
                        # back) rather than silently mark the decision accepted.
                        raise UserError(
                            f"Cannot apply merge for decision {decision_id!r}: the "
                            "provisional account has no source_native mapping to "
                            "re-point onto the candidate.",
                            code=error_codes.MUTATION_CONSTRAINT_VIOLATION,
                        )
                    if verify_accept is not None:
                        verify_accept(
                            self.accept_impact(
                                decision_id,
                                target_account_id=target_account_id,
                            )
                        )
                    record_equivalence(
                        self._db,
                        kind="account",
                        previous=provisional_id,
                        proposed=target_account_id,
                    )
                    for link_id, _ref_kind in links:
                        self._links.repoint(
                            link_id=link_id,
                            new_account_id=target_account_id,
                            decided_by=decided_by,
                            actor=self._actor,
                            in_outer_txn=True,
                        )
                    from moneybin.repositories.investment_event_members_repo import (
                        InvestmentEventMembersRepo,
                    )

                    # Membership publication owns curation after every route is represented.
                    legacy_plan = (
                        {}
                        if InvestmentEventMembersRepo(self._db).has_history()
                        else selection_plan
                    )
                    for disposal_id, selections in legacy_plan.items():
                        LotSelectionsRepo(self._db).set_for_disposal(
                            investment_transaction_id=disposal_id,
                            selections=selections,
                            actor=self._actor,
                            in_outer_txn=True,
                        )
                    self._reconcile_settings(provisional_id, target_account_id)
                    # Carry existing match decisions onto the survivor in the same
                    # transaction. They store the account_id they were made under,
                    # and both the rejected-pair key and the active-edge NodeKey are
                    # built from it — so a decision left on the merged-away account
                    # stops describing any live pair. The rejection in particular
                    # stops matching itself, and the re-match below can then
                    # auto-accept a pair the user explicitly rejected. Ordering is
                    # load-bearing: this must precede the commit that rematch_after_merge
                    # reads.
                    repointed = MatchDecisionsRepo(self._db).repoint_account(
                        from_account_id=provisional_id,
                        to_account_id=target_account_id,
                        actor=self._actor,
                        in_outer_txn=True,
                    )
                    # A transfer whose two accounts just became one is retired in
                    # there. That is a decision of the user's being undone, so it
                    # is owed the same disclosure as the dedup retirement below —
                    # dropping the count would report "0 transfers retired" over
                    # an accepted transfer this call had just reversed. Held local
                    # until the writes below have all survived; see the fold-in.
                    collapsed = repointed.accepted_transfers_retired
                    # Accept the named decision.
                    accepted_names = self._frozen_names([
                        (decision_id, provisional_id, target_account_id)
                    ])[decision_id]
                    self._decisions.update_status(
                        decision_id,
                        status="accepted",
                        decided_by=decided_by,
                        actor=self._actor,
                        provisional_account_name=accepted_names[0],
                        candidate_account_name=accepted_names[1],
                        in_outer_txn=True,
                    )
                    # Auto-reject every other pending decision that touches the
                    # provisional — both where it is the provisional (other
                    # candidates for it) AND where it is the *candidate* (some other
                    # Q→P proposal). The provisional is merged away, so a later
                    # accept of Q→P would re-point Q onto a dead account; a fresh
                    # run() re-proposes Q→C if Q really is the same account.
                    sibling_rows = self._db.execute(
                        f"""
                        SELECT decision_id, provisional_account_id, candidate_account_id
                        FROM {ACCOUNT_LINK_DECISIONS.full_name}
                        WHERE (provisional_account_id = ? OR candidate_account_id = ?)
                          AND decision_id != ?
                          AND status = 'pending'
                          AND reversed_at IS NULL
                        """,  # TableRef constant + parameterized values
                        [provisional_id, provisional_id, decision_id],
                    ).fetchall()
                    sibling_names = self._frozen_names(sibling_rows)
                    for sid, _, _ in sibling_rows:
                        self._decisions.update_status(
                            sid,
                            status="rejected",
                            decided_by=decided_by,
                            actor=self._actor,
                            provisional_account_name=sibling_names[sid][0],
                            candidate_account_name=sibling_names[sid][1],
                            in_outer_txn=True,
                        )
                    # After every decision above has recorded the names it had.
                    self._names.merge(
                        absorbed_account_id=provisional_id,
                        survivor_account_id=target_account_id,
                        keep=keep_name,
                        actor=self._actor,
                        in_outer_txn=True,
                    )
                    self._name_reviews.close(
                        provisional_id,
                        status="merged",
                        actor=self._actor,
                        in_outer_txn=True,
                    )
                else:
                    # Standalone path: reject every pending decision for this provisional.
                    pending_rows = self._db.execute(
                        f"""
                        SELECT decision_id, provisional_account_id, candidate_account_id
                        FROM {ACCOUNT_LINK_DECISIONS.full_name}
                        WHERE provisional_account_id = ?
                          AND status = 'pending'
                          AND reversed_at IS NULL
                        """,  # TableRef constant + parameterized values
                        [provisional_id],
                    ).fetchall()
                    rejected_names = self._frozen_names(pending_rows)
                    for did, _, _ in pending_rows:
                        self._decisions.update_status(
                            did,
                            status="rejected",
                            decided_by=decided_by,
                            actor=self._actor,
                            provisional_account_name=rejected_names[did][0],
                            candidate_account_name=rejected_names[did][1],
                            in_outer_txn=True,
                        )

            if not in_outer_txn:
                self._db.commit()
        except BaseException:
            if not in_outer_txn:
                self._db.rollback()
            raise
        # Only a merge that survived every write owes the disclosure. DuckDB
        # rolls a failed one back; a counter already folded into the instance
        # would not roll back with it, and the next merge here would report a
        # transfer retired that is still accepted.
        self._transfers_retired_by_collapse += collapsed
        if in_outer_txn:
            return None
        # Accept/reject changed the pending count — refresh the gauge (only
        # reached on a successful commit; the except above re-raises).
        from moneybin.services.account_resolver import (
            refresh_account_link_pending_gauge,
        )

        refresh_account_link_pending_gauge(self._db)
        if target_account_id is None:
            return None
        self._name_reviews.refresh_pending_gauge()
        return self.rematch_after_merge()

    def _reconcile_settings(
        self, absorbed_account_id: str, survivor_account_id: str
    ) -> None:
        """Move the absorbed account's settings onto the survivor, in the caller's txn.

        The absorbed row stays put so undoing the merge has nothing to un-delete.
        The rematch after commit transforms, which rebuilds what they feed.
        """
        plan = self.plan_settings(absorbed_account_id, survivor_account_id)
        if not plan.moved or plan.row is None:
            return
        row: dict[str, Any] = dict(plan.row)
        # archived, archived_at, archived_changed_at and include_in_net_worth
        # never move (see _UNMOVED_SETTING_DEFAULTS): the survivor's own values
        # ride through. A moved stamped setting takes the change time
        # AccountService.settings_update would give it.
        now_row = self._db.execute("SELECT NOW()::TIMESTAMPTZ").fetchone()
        now = now_row[0] if now_row else None
        for field_name, stamp in MERGE_CHANGE_STAMPS:
            if field_name in plan.moved:
                row[stamp] = now
        self._settings.set(
            account_id=survivor_account_id,
            official_name=row.get("official_name"),
            last_four=row.get("last_four"),
            account_subtype=row.get("account_subtype"),
            account_type=row.get("account_type"),
            holder_category=row.get("holder_category"),
            currency_code=row.get("currency_code"),
            credit_limit=row.get("credit_limit"),
            archived=row["archived"],
            archived_at=row["archived_at"],
            include_in_net_worth=row["include_in_net_worth"],
            default_cost_basis_method=row.get("default_cost_basis_method"),
            investment_source_type=row.get("investment_source_type"),
            investment_source_type_changed_at=row["investment_source_type_changed_at"],
            archived_changed_at=row["archived_changed_at"],
            account_type_changed_at=row["account_type_changed_at"],
            account_subtype_changed_at=row["account_subtype_changed_at"],
            currency_code_changed_at=row["currency_code_changed_at"],
            default_cost_basis_method_changed_at=row[
                "default_cost_basis_method_changed_at"
            ],
            actor=self._actor,
            in_outer_txn=True,
        )

    def rematch_after_merge(self) -> RefreshResult:
        """Re-run matching now that the merge made two sources' rows co-resident.

        The matcher blocks dedup candidates on ``a.account_id = b.account_id``
        (``matching/scoring.py``), so a reissued card's two sides are not even
        considered while their ids differ. The repoint above is what makes them
        candidates, and the staging views resolve it at read time — so the rows
        are matchable the instant this commits, and nothing else in the pipeline
        looks again. Skipping this is what left 377 duplicates unproposed.

        ``transform`` follows ``match`` so an auto-accepted edge collapses in
        ``core`` in the same step; ``identity`` is deliberately absent, but not
        for recursion — ``_run_identity_step`` calls ``run()`` (propose), never
        ``set()``, so it cannot re-enter here. It is absent because proposing
        new links is not this trigger's job, and running it would re-examine
        the accounts the merge just collapsed.

        Callers on the batched path (``ReviewDecisionsService.apply_identity``)
        invoke this themselves after their own commit — ``set`` returns early
        under ``in_outer_txn`` and never reaches it.

        The pass carries ``self._actor`` rather than letting ``refresh`` default:
        the decisions it writes exist because a user accepted a link on that
        surface, and ``app-integrity-invariant.md`` binds matcher-created
        decisions to the surface that caused them. ``system`` is for the
        automated callers that spec names, which this is not.

        ``transfers_retired`` sums the two ways this merge can invalidate an
        accepted transfer: its two legs turning out to be one transaction and
        its two accounts turning out to be one account. The first is the
        matcher's own reconciliation, which every trigger gets and which
        ``refresh`` already reports
        (``TransactionMatcher._retire_transfers_invalidated_by_dedup``); the
        second happens inside ``set``'s transaction and reaches no matcher, so
        it is added here. One counter because the user is owed one fact — a
        transfer they accepted is gone — and one way back for both.
        """
        # Upward call: the orchestrator's identity step composes this service,
        # so this names it back and the two modules would import each other at
        # their tops. Deferring keeps that out of a cycle; it does not make the
        # dependency go away, and test_orchestration_layering enumerates it as
        # an inversion either way.
        from moneybin.orchestration.refresh import refresh

        collapsed = self._transfers_retired_by_collapse
        self._transfers_retired_by_collapse = 0
        # Emitted here rather than where the repo reverses, because this is the
        # one seam both paths reach only after their own commit — `set` calls it
        # at the end of its post-commit tail, and the batched caller calls it
        # itself once `apply_identity` commits. Nothing the repo writes is
        # durable until one of those lands, and a counter cannot be rolled back
        # with it. Best-effort by construction, so it cannot abort the rematch
        # on the next line.
        record_account_merge_retirements(collapsed)
        try:
            # The transform rebuilds every materialized model, settings moved
            # by the merge included.
            result = refresh(self._db, steps=["match", "transform"], actor=self._actor)
        except Exception:
            # The reversal committed with the merge, but `collapsed` has already
            # been taken off the instance and is only re-attached to the result
            # below — so without this the crash takes the one fact the user is
            # owed with it, and nothing later can reconstruct it. Stated here
            # rather than at the callers because this is where the count still
            # exists. Re-raised untouched: the failure is still the caller's to
            # report, this only refuses to lose the disclosure on the way out.
            if collapsed:
                logger.warning(
                    f"! The merge reversed {collapsed} accepted transfer(s) "
                    "before the rebuild failed; that reversal stands. Inspect "
                    "with 'moneybin system audit list' and restore with "
                    "'moneybin system audit undo <operation-id>' if that was wrong"
                )
            raise
        return replace(result, transfers_retired=collapsed + result.transfers_retired)
