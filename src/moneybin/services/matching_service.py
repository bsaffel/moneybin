"""MatchingService — thin facade over the matching package's primitives.

Exposes ``run``, ``seed_priority``, ``undo``, ``get_log``, and
``count_pending`` so adapters and other services call
``MatchingService(db).method(...)`` uniformly instead of importing
:mod:`moneybin.matching.engine` / ``persistence`` / ``priority`` directly.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from moneybin.config import MatchingSettings, get_settings
from moneybin.database import Database
from moneybin.errors import UserError, exception_origin
from moneybin.matching.aliasing import (
    forward_rekeyed_transaction_ids,
    misdirected_alias_ids,
    record_committed_alias_forwarding,
    record_committed_curation_restore,
    restore_forwarded_curation,
)
from moneybin.matching.assignment import NodeKey, connected_components
from moneybin.matching.engine import MatchRunError, TransactionMatcher
from moneybin.matching.persistence import (
    count_pending_matches,
    count_unavailable_pending_matches,
    get_active_dedup_edges,
    get_match_log,
    get_match_sides,
    get_pending_matches,
)
from moneybin.matching.priority import seed_source_priority
from moneybin.matching.reconciliation import (
    record_pending_retirements,
    retire_pending_matches_removed_by_plaid,
)
from moneybin.tables import MATCH_DECISIONS

if TYPE_CHECKING:
    from moneybin.matching.engine import MatchResult
    from moneybin.repositories.match_decisions_repo import MatchDecisionsRepo

logger = logging.getLogger(__name__)

# Printed verbatim wherever a run leaves pending matches: `matches run`,
# `matches backfill`, and the refresh pipeline. One constant because all three
# once drifted into the same unrunnable invocation.
# `test_pending_matches_hint_is_runnable` executes what this string advertises.
PENDING_MATCHES_HINT = (
    "Run 'moneybin review list --type matches' to see them, then "
    "'moneybin review decide <match-id> accept --type matches' to decide"
)


class MatchingService:
    """Thin facade over :class:`TransactionMatcher` for uniform service-layer access."""

    def __init__(self, db: Database, settings: MatchingSettings | None = None) -> None:
        """Initialize MatchingService with a Database and optional MatchingSettings."""
        self._db = db
        self._settings = settings or get_settings().matching

    def _match_repo(self) -> MatchDecisionsRepo:
        """Build the audited match-decisions repo (deferred import breaks a cycle).

        This module is eagerly imported by ``services.__init__``, and the repo's
        ``base`` → ``services.audit_service`` chain re-enters that path; a
        module-top import would cycle.
        """
        from moneybin.repositories.match_decisions_repo import (
            MatchDecisionsRepo,
        )

        return MatchDecisionsRepo(self._db)

    def count_pending(self, *, match_type: str | None = None) -> int:
        """Return the number of match decisions awaiting user review.

        ``match_type`` filters to a single type; None counts all pending. Used
        for the total_count an MCP read tool needs to report ``has_more``.
        """
        return count_pending_matches(self._db, match_type=match_type)

    def count_unavailable(self) -> int:
        """Pending decisions left out of the queue because a source row is gone."""
        return count_unavailable_pending_matches(self._db)

    def retire_removed(self, *, actor: str = "system") -> int:
        """Retire matches naming a removed Plaid row, inside the caller's transaction."""
        return retire_pending_matches_removed_by_plaid(
            self._db, decisions=self._match_repo(), actor=actor
        )

    def run(
        self,
        *,
        auto_accept_transfers: bool = False,
        actor: str = "system",
        restate: bool = True,
    ) -> MatchResult:
        """Run same-record dedup (Tier 2b/3) and transfer detection (Tier 4).

        ``auto_accept_transfers`` simulates automated review — used by the
        scenario runner so evaluations can read accepted transfers from
        ``core.bridge_transfers`` without an interactive step. ``actor`` is the
        audit actor for the decisions written this run (surfaces pass
        ``"cli"``/``"mcp"``; defaults to ``"system"`` for automated callers).
        ``restate=False`` skips rebuilding the materialized models downstream of
        the decisions; only a caller that runs a full transform next passes it.
        """
        seed_source_priority(self._db, self._settings)
        # Before matching: a dead proposal holds its live side out of the
        # transfer tier. Sync retires its own; this repairs older ones.
        with self._db.transaction():
            retired = self.retire_removed(actor=actor)
        record_pending_retirements(retired)
        matcher = TransactionMatcher(self._db, self._settings, actor=actor)
        from moneybin.services.restate import restate_after_match_run

        def _restate(result: MatchResult) -> None:
            if restate:
                restate_after_match_run(self._db, result)

        # The run's own auto-accepted merges re-key transactions, and so does a
        # sync that landed a posted row for a pending one Plaid has removed —
        # neither passes through `MatchDecisionApplication`, so the forwarding is
        # invoked here. It commits on its own; a matcher run opens no transaction.
        #
        # In `finally` because a matcher run that raises still leaves durable
        # writes: it opens no transaction around itself, so each dedup tier's
        # accepted decisions are committed by the time a later reconciliation or
        # Tier-4 step raises `MatchRunError` (see `MatchRunError`'s docstring).
        # Those decisions re-key immediately -- alias liveness reads the
        # `prep.int_transactions__matched` view -- and `refresh()` records the error
        # as a step failure and carries on, so skipping the forwarding here
        # leaves the user a red `app_transaction_categories_fk` and vanished
        # notes, tags and splits until some later run happens to succeed. The
        # pass is idempotent, so running it on the way out of a failure is safe.
        #
        # The `finally` must not become the *reporter* of a failure, though: an
        # exception raised out of it replaces the one in flight, and `refresh`,
        # the CLI and the MCP surface all catch `MatchRunError` specifically to
        # report the counts it carries. A forwarding failure that displaced it
        # would turn merges the user can already see in the ledger into a
        # generic error with those counts lost, so it is logged instead. With no
        # matcher error to protect, it is still the caller's to handle after
        # the committed decisions have been restated below.
        in_flight: BaseException | None = None
        forwarding_failure: Exception | None = None
        try:
            try:
                result = matcher.run(auto_accept_transfers=auto_accept_transfers)
            except BaseException as exc:
                in_flight = exc
                raise
            finally:
                try:
                    record_committed_alias_forwarding(
                        forward_rekeyed_transaction_ids(self._db, actor=actor)
                    )
                except Exception as forwarding_error:
                    if in_flight is None:
                        forwarding_failure = forwarding_error
                    else:
                        logger.warning(
                            f"! Transaction-id alias forwarding failed at "
                            f"{exception_origin(forwarding_error)} while a matching run "
                            f"was already failing; reporting the run's own error. Any "
                            f"curation left on a superseded id is repaired by the next "
                            f"successful run."
                        )
        except MatchRunError as exc:
            try:
                _restate(exc.partial)
            except UserError as restatement_error:
                exc.restatement_error = restatement_error
                raise exc from restatement_error
            raise
        try:
            _restate(result)
        except UserError as restatement_error:
            if forwarding_failure is not None:
                raise forwarding_failure from restatement_error
            raise
        if forwarding_failure is not None:
            raise forwarding_failure
        return result

    def seed_priority(self) -> None:
        """Seed ``app.seed_source_priority`` from current MatchingSettings.

        Exposed so callers that need only the seed step (e.g. SQLMesh
        transforms that LEFT JOIN onto the priority table) can route
        through the service rather than importing the matching module
        directly.
        """
        seed_source_priority(self._db, self._settings)

    def undo(
        self, match_id: str, *, reversed_by: str = "user", actor: str = "system"
    ) -> None:
        """Reverse a match decision and give each side its curation back.

        ``reversed_by`` is the domain column (``user``/``system``); ``actor`` is
        the audit *surface* (``cli``/``mcp``/``system``), defaulting to
        ``"system"`` for automated callers — matching ``run``'s default and the
        actor taxonomy (``user`` is a ``decided_by`` value, not a surface).
        Surfaces pass their own (``cli``/``mcp``). Raises ``ValueError`` when no
        match with this id exists.

        Accepting a merge re-keys the group (ADR-015) and moves the superseded
        id's curation onto the survivor, deleting one side outright where the
        primary key cannot hold both. Reversing the decision alone would leave
        that edit on a transaction the user never edited and the deleted half
        gone for good — from the one operation the matcher advertises as
        reversible. So the reversal and the restore are one transaction.
        ``prep.int_transactions__matched`` reads ``app.match_decisions`` through
        a view, so the members this reversal moved are simply the aliased ids
        whose forwarding target was still theirs before it and is another live
        transaction after. That is the whole far side of a split component, not
        only the id that became canonical again: decisions are pairwise, so
        reversing one edge of a 3+-member group re-homes members the decision
        never named.
        """
        with self._db.transaction():
            misdirected_before = misdirected_alias_ids(self._db)
            self._match_repo().reverse(
                match_id, reversed_by=reversed_by, actor=actor, in_outer_txn=True
            )
            restored = restore_forwarded_curation(
                self._db,
                revived_ids=misdirected_alias_ids(self._db) - misdirected_before,
                actor=actor,
            )
        if restored:
            logger.info(
                f"↩️  Returned {restored} curation row(s) to the transaction they "
                f"were written on"
            )
        record_committed_curation_restore(restored)
        from moneybin.services.restate import restate_after_write

        restate_after_write(self._db, [MATCH_DECISIONS], committed_change="undo")

    def get_log(
        self, *, limit: int | None = 50, match_type: str | None = None
    ) -> list[dict[str, Any]]:
        """Return recent match decisions for display.

        Wraps :func:`moneybin.matching.persistence.get_match_log`.
        """
        return get_match_log(self._db, limit=limit, match_type=match_type)

    def _compute_component_keys(self) -> dict[tuple[str, str, str], str]:
        """Build a map from (account_id, source_type, stid) to component_key.

        Fetches all active (accepted + pending) non-reversed dedup edges, builds
        connected components via UnionFind, and keys each by the MIN ``match_id``
        among its edges. A key built from member ids would carry the account
        number a tabular ``source_transaction_id`` can hold.

        This is a *prospective* grouping identifier, NOT the prep fold's
        ``match_group_id``: the fold groups accepted edges only, so a cluster
        that is still pending review has a non-null ``component_key`` here while
        its ``match_group_id`` in ``core``/``prep`` is NULL until the edges are
        accepted. Use it to cluster the review queue, not to join against core.

        Returns a dict keyed on (account_id, source_type, stid).
        """
        rows = get_active_dedup_edges(self._db, statuses=("accepted", "pending"))
        edges: list[tuple[NodeKey, NodeKey]] = [
            (
                (e["source_type_a"], e["source_transaction_id_a"], e["account_id"]),
                (e["source_type_b"], e["source_transaction_id_b"], e["account_id"]),
            )
            for e in rows
        ]
        match_ids: dict[NodeKey, str] = {}
        for edge, row in zip(edges, rows, strict=True):
            for node in edge:
                match_ids[node] = min(
                    match_ids.get(node, row["match_id"]), row["match_id"]
                )
        result: dict[tuple[str, str, str], str] = {}
        for members in connected_components(edges):
            component_key = min(match_ids[node] for node in members)
            for st, stid, member_acct in members:
                result[(member_acct, st, stid)] = component_key
        return result

    def _component_key_for_row(
        self, row: dict[str, Any], comp_keys: dict[tuple[str, str, str], str]
    ) -> str:
        """Resolve a pending dedup row's component_key, warning on the fallback.

        Every pending dedup edge's side-A node is, by construction, a member of
        the active-edge component map. If it ever isn't, the row would silently
        split into its own single-edge cluster (over-counting groups, fragmenting
        the review queue) — so emit a warning to make that anomaly observable
        rather than degrading without a signal.
        """
        lookup_key = (
            row["account_id"],
            row["source_type_a"],
            row["source_transaction_id_a"],
        )
        component_key = comp_keys.get(lookup_key)
        if component_key is None:
            logger.warning(
                f"Pending dedup match {row['match_id']} side-A node absent from the "
                f"active dedup edge map; treating it as its own cluster"
            )
            return row["match_id"]
        return component_key

    def get_pending(
        self,
        *,
        match_type: str | None = None,
        limit: int | None = None,
        match_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return pending match decisions with both transactions and a component_key.

        ``transaction_a`` and ``transaction_b`` hold each side's account, date,
        amount, currency and description, or None when that source row is not
        loaded. They are read for the whole page at once.

        Dedup rows share a ``component_key`` when they belong to the same
        connected component of active+pending dedup edges, so the reviewer can
        cluster copies of one transaction. This is a prospective grouping id, not
        the prep fold's ``match_group_id`` (which groups accepted edges only) —
        see ``_compute_component_keys``; don't use it to join against core.
        Transfer rows are not grouped; their ``component_key`` is their own
        ``match_id``.

        ``limit`` and optional exact ``match_id`` are pushed to SQL.
        """
        rows = get_pending_matches(
            self._db, match_type=match_type, limit=limit, match_id=match_id
        )
        if not rows:
            return rows

        # Build component keys once for all pending dedup rows in this call
        comp_keys = self._compute_component_keys()
        sides = get_match_sides(self._db, [str(row["match_id"]) for row in rows])

        enriched: list[dict[str, Any]] = []
        for row in rows:
            if row.get("match_type") == "dedup":
                component_key = self._component_key_for_row(row, comp_keys)
            else:
                # Transfers are ungrouped; each edge is its own cluster
                component_key = row["match_id"]
            enriched.append({
                **row,
                "component_key": component_key,
                "transaction_a": sides.get((row["match_id"], "a")),
                "transaction_b": sides.get((row["match_id"], "b")),
            })

        return enriched
