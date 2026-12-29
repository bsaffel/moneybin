"""Tests for MerchantResolver (M1T adopt-or-mint ladder)."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from moneybin.database import Database
from moneybin.privacy.payloads.merchants import MerchantLinksRunPayload
from moneybin.repositories.merchant_link_decisions_repo import MerchantLinkDecisionsRepo
from moneybin.repositories.merchant_links_repo import MerchantLinksRepo
from moneybin.services.audit_service import AuditService
from moneybin.services.categorization.applier import MatchApplier
from moneybin.services.merchant_links_service import MerchantLinksService
from moneybin.services.merchant_resolver import (
    MerchantResolution,
    MerchantResolver,
)
from moneybin.services.mutation_context import operation
from moneybin.services.undo_service import UndoService
from tests.moneybin.db_helpers import ensure_category


@pytest.fixture()
def applier(db: Database) -> MatchApplier:
    """MatchApplier bound to the test database."""
    return MatchApplier(db, audit=AuditService(db))


def test_rung1_adopts_bound_id(db: Database, applier: MatchApplier) -> None:
    r = MerchantResolver(db)
    r._links.insert(  # pyright: ignore[reportPrivateUsage]
        link_id="lk1",
        merchant_id="mBound",
        ref_kind="merchant_entity_id",
        ref_value="ent1",
        source_type="plaid",
        decided_by="auto",
        actor="system",
    )
    res = r.resolve(
        merchant_entity_id="ent1",
        source_type="plaid",
        provider_merchant_name="Whatever",
        name_match=None,
        bindings=r.load_bindings(),
        rejected=set(),
        pending=set(),
        applier=applier,
    )
    assert res == MerchantResolution(
        merchant_id="mBound", outcome="adopted", created=False
    )


def test_rung2_exact_name_match_auto_binds(db: Database, applier: MatchApplier) -> None:
    r = MerchantResolver(db)
    name_match = {"merchant_id": "mExact", "strength": "exact"}
    res = r.resolve(
        merchant_entity_id="ent2",
        source_type="plaid",
        provider_merchant_name="Starbucks",
        name_match=name_match,
        bindings={},
        rejected=set(),
        pending=set(),
        applier=applier,
    )
    assert res.merchant_id == "mExact" and res.outcome == "auto_bound"
    assert r._links.lookup("plaid", "ent2") == "mExact"  # pyright: ignore[reportPrivateUsage]


def test_rung3_fuzzy_proposes_and_does_not_bind(
    db: Database, applier: MatchApplier
) -> None:
    r = MerchantResolver(db)
    name_match = {"merchant_id": "mFuzzy", "strength": "fuzzy"}
    res = r.resolve(
        merchant_entity_id="ent3",
        source_type="plaid",
        provider_merchant_name="Star Bucks",
        name_match=name_match,
        bindings={},
        rejected=set(),
        pending=set(),
        applier=applier,
    )
    assert res.merchant_id == "mFuzzy" and res.outcome == "proposed"
    assert r._links.lookup("plaid", "ent3") is None  # pyright: ignore[reportPrivateUsage]
    assert len(r._decisions.list_pending()) == 1  # pyright: ignore[reportPrivateUsage]


def test_rung4_mints_plaid_merchant_and_binds(
    db: Database, applier: MatchApplier
) -> None:
    r = MerchantResolver(db)
    res = r.resolve(
        merchant_entity_id="ent4",
        source_type="plaid",
        provider_merchant_name="New Cafe",
        name_match=None,
        bindings={},
        rejected=set(),
        pending=set(),
        applier=applier,
    )
    assert res.created and res.outcome == "minted"
    assert r._links.lookup("plaid", "ent4") == res.merchant_id  # pyright: ignore[reportPrivateUsage]


def _lookup_canonical_name(db: Database, merchant_id: str) -> str | None:
    """Return canonical_name for a minted merchant from app.user_merchants."""
    row = db.execute(
        "SELECT canonical_name FROM app.user_merchants WHERE merchant_id = ?",
        [merchant_id],
    ).fetchone()
    return str(row[0]) if row else None


def test_rung4_mints_with_placeholder_when_name_is_none(
    db: Database, applier: MatchApplier
) -> None:
    """Rung-4 mint: provider_merchant_name=None → canonical_name '(Plaid merchant)'.

    When Plaid sends an entity id but no merchant name, the stored canonical_name
    must be the readable placeholder '(Plaid merchant)' — NOT the opaque entity id.
    The placeholder never collides or merges entities: merchant_id is a fresh UUID
    PK and canonical_name has no UNIQUE constraint on app.user_merchants.
    """
    r = MerchantResolver(db)
    res = r.resolve(
        merchant_entity_id="ent_noname_none",
        source_type="plaid",
        provider_merchant_name=None,
        name_match=None,
        bindings={},
        rejected=set(),
        pending=set(),
        applier=applier,
    )
    assert res.outcome == "minted" and res.created is True
    assert _lookup_canonical_name(db, res.merchant_id or "") == "(Plaid merchant)", (  # type: ignore[arg-type]
        "nameless Plaid entity must use readable placeholder, not entity id"
    )


def test_rung4_mints_with_placeholder_when_name_is_empty_string(
    db: Database, applier: MatchApplier
) -> None:
    """Rung-4 mint: provider_merchant_name='' → canonical_name '(Plaid merchant)'."""
    r = MerchantResolver(db)
    res = r.resolve(
        merchant_entity_id="ent_noname_empty",
        source_type="plaid",
        provider_merchant_name="",
        name_match=None,
        bindings={},
        rejected=set(),
        pending=set(),
        applier=applier,
    )
    assert res.outcome == "minted" and res.created is True
    assert _lookup_canonical_name(db, res.merchant_id or "") == "(Plaid merchant)"  # type: ignore[arg-type]


def test_rung4_mints_with_placeholder_when_name_is_whitespace(
    db: Database, applier: MatchApplier
) -> None:
    """Rung-4 mint: provider_merchant_name='   ' → canonical_name '(Plaid merchant)'."""
    r = MerchantResolver(db)
    res = r.resolve(
        merchant_entity_id="ent_noname_ws",
        source_type="plaid",
        provider_merchant_name="   ",
        name_match=None,
        bindings={},
        rejected=set(),
        pending=set(),
        applier=applier,
    )
    assert res.outcome == "minted" and res.created is True
    assert _lookup_canonical_name(db, res.merchant_id or "") == "(Plaid merchant)"  # type: ignore[arg-type]


def test_rung4_mints_with_real_name_when_name_is_provided(
    db: Database, applier: MatchApplier
) -> None:
    """Control: provider_merchant_name='Real Merchant' → canonical_name 'Real Merchant'."""
    r = MerchantResolver(db)
    res = r.resolve(
        merchant_entity_id="ent_realname",
        source_type="plaid",
        provider_merchant_name="Real Merchant",
        name_match=None,
        bindings={},
        rejected=set(),
        pending=set(),
        applier=applier,
    )
    assert res.outcome == "minted" and res.created is True
    assert _lookup_canonical_name(db, res.merchant_id or "") == "Real Merchant"  # type: ignore[arg-type]


def test_harvest_degrades_when_bridge_absent(db: Database) -> None:
    """harvest() returns MerchantLinksRunPayload(0, 0) on a never-transformed DB.

    The ``db`` fixture has the app tables (merchant_links, transaction_categories)
    but SQLMesh has not run, so ``core.bridge_merchant_entities`` does not exist.
    Without the CatalogException guard the harvest SELECT raises raw — and
    ``merchants_links_run`` (MCP, no ``handle_cli_errors`` wrapper) would surface
    it. The guard must degrade gracefully like ``list_pending``/``count_pending``.
    """
    view_present = db.execute(
        "SELECT COUNT(*) FROM duckdb_views() "
        "WHERE schema_name = 'core' AND view_name = 'bridge_merchant_entities'"
    ).fetchone()
    assert view_present is not None and view_present[0] == 0, (
        "precondition: core.bridge_merchant_entities must be absent for this test "
        "to exercise the CatalogException guard"
    )

    r = MerchantResolver(db)
    assert r.harvest() == MerchantLinksRunPayload(bound=0, conflicts=0)


def test_propose_dedups_pending_decisions(db: Database) -> None:
    """Two proposals for the same (ref_value, candidate) create exactly ONE pending row.

    N uncategorized txns sharing one unbound fuzzy entity must not stack N
    duplicate pending decisions, and a re-run must not re-propose. The dedup
    guard in ``_propose`` skips the insert when a pending, non-reversed decision
    already proposes that binding.
    """
    r = MerchantResolver(db)
    name_match = {"merchant_id": "mFuzzyDup", "strength": "fuzzy"}

    for _ in range(2):
        res = r.resolve(
            merchant_entity_id="entDup",
            source_type="plaid",
            provider_merchant_name="Star Bucks",
            name_match=name_match,
            bindings={},
            rejected=set(),
            pending=set(),
            applier=MatchApplier(db, audit=AuditService(db)),
        )
        # Categorization still uses the candidate merchant on every call.
        assert res.merchant_id == "mFuzzyDup" and res.outcome == "proposed"

    pending = r._decisions.list_pending()  # pyright: ignore[reportPrivateUsage]
    dup_pending = [d for d in pending if d["ref_value"] == "entDup"]
    assert len(dup_pending) == 1, (
        f"expected exactly one pending decision for entDup; got {len(dup_pending)}"
    )


def test_decision_blocks_propose_scoped_to_source_type(
    db: Database,
) -> None:
    """_decision_blocks_propose is keyed on (source_type, ref_value, candidate).

    A rejected decision for (source_type='plaid', ref_value='E1', candidate='M1')
    must NOT block _propose for (source_type='simplefin', 'E1', 'M1') — the
    two source types are distinct pairings even when ref_value and candidate
    are identical.
    """
    r = MerchantResolver(db)
    # Seed a rejected decision for the plaid source.
    r._decisions.insert(  # pyright: ignore[reportPrivateUsage]
        decision_id="dbp_plaid",
        ref_kind="merchant_entity_id",
        ref_value="E1",
        source_type="plaid",
        provider_merchant_name=None,
        candidate_merchant_id="M1",
        confidence_score=0.5,
        match_signals={},
        decided_by="auto",
        actor="system",
        status="rejected",
    )

    # simplefin with the same ref_value + candidate must NOT be blocked.
    blocks = r._decision_blocks_propose(  # pyright: ignore[reportPrivateUsage]
        "E1", "simplefin", "M1"
    )
    assert not blocks, (
        "plaid-rejected decision must not block a simplefin proposal for the same "
        "(ref_value, candidate)"
    )

    # plaid itself IS blocked.
    blocks_plaid = r._decision_blocks_propose(  # pyright: ignore[reportPrivateUsage]
        "E1", "plaid", "M1"
    )
    assert blocks_plaid, "plaid decision must still be blocked after rejection"


def test_load_rejected_returns_only_rejected_non_reversed(
    db: Database,
) -> None:
    """load_rejected() returns only (source_type, ref_value, candidate) for rejected, non-reversed decisions.

    Seeds three decisions: one rejected (must be in result), one pending (must
    not be in result), and one rejected-then-reversed (must not be in result).
    """
    r = MerchantResolver(db)
    decisions = r._decisions  # pyright: ignore[reportPrivateUsage]

    # Rejected, non-reversed — should appear.
    decisions.insert(
        decision_id="lr_rejected",
        ref_kind="merchant_entity_id",
        ref_value="E_REJ",
        source_type="plaid",
        provider_merchant_name=None,
        candidate_merchant_id="M_REJ",
        confidence_score=0.5,
        match_signals={},
        decided_by="auto",
        actor="system",
        status="pending",
    )
    decisions.update_status(
        "lr_rejected", status="rejected", decided_by="user", actor="cli"
    )

    # Pending — must NOT appear.
    decisions.insert(
        decision_id="lr_pending",
        ref_kind="merchant_entity_id",
        ref_value="E_PEND",
        source_type="plaid",
        provider_merchant_name=None,
        candidate_merchant_id="M_PEND",
        confidence_score=0.5,
        match_signals={},
        decided_by="auto",
        actor="system",
        status="pending",
    )

    # Rejected then reversed — must NOT appear.
    decisions.insert(
        decision_id="lr_reversed",
        ref_kind="merchant_entity_id",
        ref_value="E_REV",
        source_type="plaid",
        provider_merchant_name=None,
        candidate_merchant_id="M_REV",
        confidence_score=0.5,
        match_signals={},
        decided_by="auto",
        actor="system",
        status="pending",
    )
    decisions.update_status(
        "lr_reversed", status="rejected", decided_by="user", actor="cli"
    )
    # Mark as reversed.
    db.execute(
        "UPDATE app.merchant_link_decisions SET reversed_at = CURRENT_TIMESTAMP, "
        "reversed_by = 'user' WHERE decision_id = 'lr_reversed'"
    )

    result = r.load_rejected()

    assert ("plaid", "E_REJ", "M_REJ") in result, (
        "rejected non-reversed must be in result"
    )
    assert ("plaid", "E_PEND", "M_PEND") not in result, "pending must not be in result"
    assert ("plaid", "E_REV", "M_REV") not in result, "reversed must not be in result"


def test_rejected_fuzzy_candidate_mints_new_merchant(
    db: Database, applier: MatchApplier
) -> None:
    """Rejected fuzzy candidate → resolve() falls through to rung 4 and mints.

    The user rejected (plaid, E1) → M1 (fuzzy). On the next resolve() call,
    the spec says: "reject → resolver mints a new merchant for the id on its
    next pass." The result must have outcome='minted', created=True, and
    merchant_id != 'M1'.
    """
    r = MerchantResolver(db)
    rejected: set[tuple[str, str, str]] = {("plaid", "E1", "M1")}
    name_match = {"merchant_id": "M1", "strength": "contains"}
    bindings: dict[tuple[str, str], str] = {}

    res = r.resolve(
        merchant_entity_id="E1",
        source_type="plaid",
        provider_merchant_name="Coffee Co",
        name_match=name_match,
        bindings=bindings,
        rejected=rejected,
        pending=set(),
        applier=applier,
    )

    assert res.outcome == "minted", f"expected minted, got {res.outcome!r}"
    assert res.created is True
    assert res.merchant_id != "M1", (
        "must mint a NEW merchant, not return the rejected one"
    )
    # The minted merchant must be bound in the cache so later txns with E1 adopt it.
    assert ("plaid", "E1") in bindings, "binding must be recorded"
    assert bindings[("plaid", "E1")] == res.merchant_id


def test_rejected_exact_candidate_also_mints(
    db: Database, applier: MatchApplier
) -> None:
    """Rejected exact-match candidate → resolve() also falls through to rung 4 (mint).

    A rejection overrides BOTH fuzzy and exact candidates — the user said
    "not this merchant"; minting a distinct entity is the spec-faithful response.
    """
    r = MerchantResolver(db)
    rejected: set[tuple[str, str, str]] = {("plaid", "E2", "M2")}
    name_match = {"merchant_id": "M2", "strength": "exact"}

    res = r.resolve(
        merchant_entity_id="E2",
        source_type="plaid",
        provider_merchant_name="Exact Match Co",
        name_match=name_match,
        bindings={},
        rejected=rejected,
        pending=set(),
        applier=applier,
    )

    assert res.outcome == "minted", (
        f"expected minted for rejected exact, got {res.outcome!r}"
    )
    assert res.created is True
    assert res.merchant_id != "M2"


def test_non_rejected_fuzzy_still_proposes(db: Database, applier: MatchApplier) -> None:
    """Non-rejected fuzzy match still proposes (regression guard — current behavior preserved)."""
    r = MerchantResolver(db)
    name_match = {"merchant_id": "M3", "strength": "fuzzy"}

    res = r.resolve(
        merchant_entity_id="E3",
        source_type="plaid",
        provider_merchant_name="Fuzzy Co",
        name_match=name_match,
        bindings={},
        rejected=set(),  # nothing rejected
        pending=set(),
        applier=applier,
    )

    assert res.outcome == "proposed"
    assert res.merchant_id == "M3"


def test_rejected_decision_not_reproposed(db: Database, applier: MatchApplier) -> None:
    """A user-rejected (non-reversed) decision suppresses re-proposing the same binding.

    Regression for the M1T review finding: ``_pending_decision_exists`` matched
    only ``status='pending'``, so a rejected harvest/resolve conflict was
    re-proposed on every subsequent run and the queue never drained. The dedup
    guard must also block on a ``rejected`` decision (``reversed_at IS NULL``).
    """
    r = MerchantResolver(db)
    name_match = {"merchant_id": "mRej", "strength": "fuzzy"}

    # First contact → one pending proposal.
    r.resolve(
        merchant_entity_id="entRej",
        source_type="plaid",
        provider_merchant_name="Star Bucks",
        name_match=name_match,
        bindings={},
        rejected=set(),
        pending=set(),
        applier=applier,
    )
    pending = [
        d
        for d in r._decisions.list_pending()  # pyright: ignore[reportPrivateUsage]
        if d["ref_value"] == "entRej"
    ]
    assert len(pending) == 1
    decision_id = pending[0]["decision_id"]

    # User rejects it.
    r._decisions.update_status(  # pyright: ignore[reportPrivateUsage]
        decision_id, status="rejected", decided_by="user", actor="cli"
    )

    # Re-contact with empty rejected set — the _decision_blocks_propose dedup
    # guard (DB-level) must still prevent re-proposing the same candidate.
    r.resolve(
        merchant_entity_id="entRej",
        source_type="plaid",
        provider_merchant_name="Star Bucks",
        name_match=name_match,
        bindings={},
        rejected=set(),
        pending=set(),
        applier=applier,
    )
    pending_after = [
        d
        for d in r._decisions.list_pending()  # pyright: ignore[reportPrivateUsage]
        if d["ref_value"] == "entRej"
    ]
    assert len(pending_after) == 0, (
        "a rejected candidate must not be re-proposed (queue would never drain)"
    )


# ---------------------------------------------------------------------------
# _propose return value (Finding B)
# ---------------------------------------------------------------------------


def test_propose_returns_false_when_blocked(db: Database) -> None:
    """_propose returns False when an existing pending decision blocks re-proposal.

    An already-pending (source, ref_value, candidate) triple must return False
    so harvest() can distinguish "newly queued" from "already in queue".
    """
    r = MerchantResolver(db)
    # Pre-seed a pending decision for (plaid, E_BP, M_BP).
    r._decisions.insert(  # pyright: ignore[reportPrivateUsage]
        decision_id="bp_existing",
        ref_kind="merchant_entity_id",
        ref_value="E_BP",
        source_type="plaid",
        provider_merchant_name=None,
        candidate_merchant_id="M_BP",
        confidence_score=0.5,
        match_signals={},
        decided_by="auto",
        actor="system",
        status="pending",
    )

    result = r._propose(  # pyright: ignore[reportPrivateUsage]
        "E_BP",
        "plaid",
        None,
        "M_BP",
        confidence_score=0.5,
        match_reason="fuzzy_name",
    )
    assert result is False, (
        "_propose must return False when blocked by existing pending"
    )


def test_propose_returns_true_when_fresh(db: Database) -> None:
    """_propose returns True when a decision is newly inserted (no existing block)."""
    r = MerchantResolver(db)

    result = r._propose(  # pyright: ignore[reportPrivateUsage]
        "E_FRESH",
        "plaid",
        None,
        "M_FRESH",
        confidence_score=0.5,
        match_reason="fuzzy_name",
    )
    assert result is True, "_propose must return True for a fresh (unblocked) insertion"

    # Confirm the decision was actually inserted.
    pending = r._decisions.list_pending()  # pyright: ignore[reportPrivateUsage]
    assert any(d["ref_value"] == "E_FRESH" for d in pending), (
        "a returned-True _propose must have inserted the decision"
    )


# ---------------------------------------------------------------------------
# harvest() conflict counting (Finding B)
# ---------------------------------------------------------------------------


def _setup_bridge_table(db: Database) -> None:
    """Create core schema and a real bridge_merchant_entities table for mutation tests."""
    db.execute("CREATE SCHEMA IF NOT EXISTS core")
    db.execute(
        "CREATE TABLE IF NOT EXISTS core.bridge_merchant_entities ("
        "  transaction_id VARCHAR PRIMARY KEY, "
        "  merchant_entity_id VARCHAR, "
        "  merchant_entity_source_type VARCHAR, "
        "  source_merchant_name VARCHAR"
        ")"
    )


def _create_assigned_merchants(db: Database) -> None:
    """Create the merchants that seeded categorizations name; harvest skips others."""
    db.execute(
        """
        INSERT INTO app.user_merchants
            (merchant_id, canonical_name, match_type, created_by)
        SELECT DISTINCT merchant_id, merchant_id, 'oneOf', 'user'
        FROM app.transaction_categories
        WHERE merchant_id NOT IN (SELECT merchant_id FROM app.user_merchants)
        """
    )


def test_harvest_ignores_a_deleted_merchant(db: Database) -> None:
    _seed_categorized_entity(db)
    db.execute("DELETE FROM app.user_merchants")

    MerchantResolver(db).harvest()

    assert _linked_to(db) is None
    assert _pending(db) == []


def test_harvest_conflict_not_counted_when_already_queued(db: Database) -> None:
    """harvest() returns conflicts=0 when the conflict is already in the queue.

    If a pending decision already blocks _propose, the conflict must NOT be
    counted again — re-running harvest on pre-existing data must not inflate
    the conflict count reported to the user.
    """
    _setup_bridge_table(db)

    # Seed two transactions: same merchant_entity_id, two different merchant_ids.
    # This creates a conflict scenario for harvest().
    db.execute(
        "INSERT INTO core.bridge_merchant_entities VALUES "
        "('txn_c1', 'ent_conflict', 'plaid', NULL), "
        "('txn_c2', 'ent_conflict', 'plaid', NULL)"
    )
    db.execute(
        """
        INSERT INTO app.transaction_categories (transaction_id, category_id, merchant_id)
        VALUES ('txn_c1', ?, 'm_dominant'),
               ('txn_c2', ?, 'm_other')
        """,
        [ensure_category(db, "Shopping"), ensure_category(db, "Shopping")],
    )

    # Pre-insert a pending decision for the dominant candidate (higher count).
    # dominant = max(pairs, key=lambda p: (p[1], p[0]))[0]
    # Both have count=1, tie-break by merchant_id str → 'm_other' > 'm_dominant'
    # so dominant = 'm_other'. Pre-insert for 'm_other'.
    r = MerchantResolver(db)
    r._decisions.insert(  # pyright: ignore[reportPrivateUsage]
        decision_id="pre_queued",
        ref_kind="merchant_entity_id",
        ref_value="ent_conflict",
        source_type="plaid",
        provider_merchant_name=None,
        candidate_merchant_id="m_other",
        confidence_score=0.5,
        match_signals={},
        decided_by="auto",
        actor="system",
        status="pending",
    )

    _create_assigned_merchants(db)
    result = r.harvest()
    assert result.conflicts == 0, (
        "already-queued conflict must not be re-counted (harvest is idempotent for conflicts)"
    )


def test_harvest_conflict_counted_when_fresh(db: Database) -> None:
    """harvest() returns conflicts=1 when a genuine new conflict is queued.

    Control test: without a pre-existing decision, the conflict IS newly
    queued and must be counted as 1.
    """
    _setup_bridge_table(db)

    # Same conflict scenario, no pre-existing pending decision.
    db.execute(
        "INSERT INTO core.bridge_merchant_entities VALUES "
        "('txn_f1', 'ent_fresh_c', 'plaid', NULL), "
        "('txn_f2', 'ent_fresh_c', 'plaid', NULL)"
    )
    db.execute(
        """
        INSERT INTO app.transaction_categories (transaction_id, category_id, merchant_id)
        VALUES ('txn_f1', ?, 'mf_a'),
               ('txn_f2', ?, 'mf_b')
        """,
        [ensure_category(db, "Shopping"), ensure_category(db, "Shopping")],
    )

    _create_assigned_merchants(db)
    result = MerchantResolver(db).harvest()
    assert result.conflicts == 1, "a freshly queued conflict must be counted as 1"


# ---------------------------------------------------------------------------
# harvest() BinderException guard (Finding #6)
# ---------------------------------------------------------------------------


def test_harvest_degrades_when_bridge_stale(db: Database) -> None:
    """harvest() returns MerchantLinksRunPayload(0, 0) when the bridge lacks entity columns.

    On a DB where ``core.bridge_merchant_entities`` exists but predates
    ``merchant_entity_id`` / ``merchant_entity_source_type`` (e.g. upgraded
    from an older schema), DuckDB raises ``BinderException`` (missing column).
    Without the BinderException guard the SELECT escapes and
    ``merchants_links_run`` (MCP, no ``handle_cli_errors`` wrapper) raises raw.
    The guard must degrade gracefully like the CatalogException guard.
    """
    db.execute("CREATE SCHEMA IF NOT EXISTS core")
    db.execute("CREATE TABLE core.bridge_merchant_entities (transaction_id VARCHAR)")
    db.execute("INSERT INTO core.bridge_merchant_entities VALUES ('txn_stale')")

    r = MerchantResolver(db)
    assert r.harvest() == MerchantLinksRunPayload(bound=0, conflicts=0)


# ---------------------------------------------------------------------------
# harvest() respects rejected decisions (Finding #5)
# ---------------------------------------------------------------------------


def _setup_bridge_table_with_entity(db: Database) -> None:
    """Create the bridge table including entity columns for rejected-filter tests."""
    db.execute("CREATE SCHEMA IF NOT EXISTS core")
    db.execute(
        "CREATE TABLE IF NOT EXISTS core.bridge_merchant_entities ("
        "  transaction_id VARCHAR PRIMARY KEY, "
        "  merchant_entity_id VARCHAR, "
        "  merchant_entity_source_type VARCHAR, "
        "  source_merchant_name VARCHAR"
        ")"
    )


def test_harvest_skips_rejected_sole_merchant(db: Database) -> None:
    """harvest() leaves an entity unbound when its only observed merchant was rejected.

    If the user rejected (source_type, entity_id) → merchant_id, harvest must
    NOT bind the entity to that rejected merchant — even when it is the only
    observed merchant for the entity id.
    """
    _setup_bridge_table_with_entity(db)
    db.execute(
        "INSERT INTO core.bridge_merchant_entities VALUES ('txn_r1', 'ent_rej', 'plaid', NULL)"
    )
    db.execute(
        """
        INSERT INTO app.transaction_categories (transaction_id, category_id, merchant_id)
        VALUES ('txn_r1', ?, 'mRej')
        """,
        [ensure_category(db, "Shopping")],
    )
    r = MerchantResolver(db)
    # Pre-seed a rejected decision for (plaid, ent_rej, mRej).
    r._decisions.insert(  # pyright: ignore[reportPrivateUsage]
        decision_id="d_rej1",
        ref_kind="merchant_entity_id",
        ref_value="ent_rej",
        source_type="plaid",
        provider_merchant_name=None,
        candidate_merchant_id="mRej",
        confidence_score=0.5,
        match_signals={},
        decided_by="auto",
        actor="system",
        status="pending",
    )
    r._decisions.update_status(  # pyright: ignore[reportPrivateUsage]
        "d_rej1", status="rejected", decided_by="user", actor="cli"
    )

    _create_assigned_merchants(db)
    result = r.harvest()

    assert result.bound == 0, "rejected sole merchant must NOT be bound"
    assert r._links.lookup("plaid", "ent_rej") is None, (  # pyright: ignore[reportPrivateUsage]
        "rejected merchant must not be linked"
    )


def test_harvest_binds_non_rejected_sole_merchant(db: Database) -> None:
    """Control: single non-rejected merchant IS bound (current behavior preserved)."""
    _setup_bridge_table_with_entity(db)
    db.execute(
        "INSERT INTO core.bridge_merchant_entities VALUES ('txn_nr1', 'ent_ok', 'plaid', NULL)"
    )
    db.execute(
        """
        INSERT INTO app.transaction_categories (transaction_id, category_id, merchant_id)
        VALUES ('txn_nr1', ?, 'mOk')
        """,
        [ensure_category(db, "Shopping")],
    )

    _create_assigned_merchants(db)
    result = MerchantResolver(db).harvest()

    assert result.bound == 1
    assert MerchantResolver(db)._links.lookup("plaid", "ent_ok") == "mOk"  # pyright: ignore[reportPrivateUsage]


def test_harvest_proposes_non_rejected_candidate_in_conflict(db: Database) -> None:
    """harvest() never proposes a rejected merchant; picks a non-rejected dominant instead.

    When the highest-count (dominant) merchant is rejected, harvest must filter
    it from the candidate set before choosing which candidate to propose. After
    filtering, the remaining merchants still constitute a conflict → harvest
    proposes the dominant of the survivors. The rejected merchant must never
    appear as the proposed candidate.
    """
    _setup_bridge_table_with_entity(db)
    # m_rejected appears twice (dominant by count) but is rejected.
    # m_zzz and m_aaa each appear once → genuine conflict after filtering.
    db.execute(
        "INSERT INTO core.bridge_merchant_entities VALUES "
        "('txn_pr1', 'ent_prc', 'plaid', NULL), "
        "('txn_pr2', 'ent_prc', 'plaid', NULL), "
        "('txn_pr3', 'ent_prc', 'plaid', NULL), "
        "('txn_pr4', 'ent_prc', 'plaid', NULL)"
    )
    db.execute(
        """
        INSERT INTO app.transaction_categories (transaction_id, category_id, merchant_id)
        VALUES ('txn_pr1', ?, 'm_rejected'),
               ('txn_pr2', ?, 'm_rejected'),
               ('txn_pr3', ?, 'm_zzz'),
               ('txn_pr4', ?, 'm_aaa')
        """,
        [
            ensure_category(db, "Shopping"),
            ensure_category(db, "Shopping"),
            ensure_category(db, "Shopping"),
            ensure_category(db, "Shopping"),
        ],
    )
    r = MerchantResolver(db)
    r._decisions.insert(  # pyright: ignore[reportPrivateUsage]
        decision_id="d_prc_rej",
        ref_kind="merchant_entity_id",
        ref_value="ent_prc",
        source_type="plaid",
        provider_merchant_name=None,
        candidate_merchant_id="m_rejected",
        confidence_score=0.5,
        match_signals={},
        decided_by="auto",
        actor="system",
        status="pending",
    )
    r._decisions.update_status(  # pyright: ignore[reportPrivateUsage]
        "d_prc_rej", status="rejected", decided_by="user", actor="cli"
    )

    _create_assigned_merchants(db)
    result = r.harvest()

    # live_pairs after filtering = [('m_zzz', 1), ('m_aaa', 1)] — 2 distinct merchants → conflict
    pending = r._decisions.list_pending()  # pyright: ignore[reportPrivateUsage]
    pending_for_ent = [d for d in pending if d["ref_value"] == "ent_prc"]
    assert result.conflicts == 1, "one new conflict must be queued after filtering"
    assert len(pending_for_ent) == 1
    proposed = pending_for_ent[0]["candidate_merchant_id"]
    assert proposed != "m_rejected", "the rejected merchant must never be proposed"


# ---------------------------------------------------------------------------
# harvest() skips entities with a PENDING decision (Bug #8)
# ---------------------------------------------------------------------------


def test_load_pending_returns_only_pending_non_reversed(db: Database) -> None:
    """load_pending() returns only (source_type, ref_value) for pending, non-reversed decisions.

    Seeds three decisions: one pending (must be in result), one accepted
    (must NOT be in result — different status), one pending-then-reversed
    (must NOT be in result — reversed_at IS NOT NULL).
    """
    r = MerchantResolver(db)
    decisions = r._decisions  # pyright: ignore[reportPrivateUsage]

    # Pending, non-reversed — should appear.
    decisions.insert(
        decision_id="lp_pending",
        ref_kind="merchant_entity_id",
        ref_value="E_LP_PEND",
        source_type="plaid",
        provider_merchant_name=None,
        candidate_merchant_id="M_LP",
        confidence_score=0.5,
        match_signals={},
        decided_by="auto",
        actor="system",
        status="pending",
    )

    # Accepted — must NOT appear.
    decisions.insert(
        decision_id="lp_accepted",
        ref_kind="merchant_entity_id",
        ref_value="E_LP_ACC",
        source_type="plaid",
        provider_merchant_name=None,
        candidate_merchant_id="M_LP_A",
        confidence_score=0.5,
        match_signals={},
        decided_by="auto",
        actor="system",
        status="pending",
    )
    decisions.update_status(
        "lp_accepted", status="accepted", decided_by="user", actor="cli"
    )

    # Pending then reversed — must NOT appear.
    decisions.insert(
        decision_id="lp_reversed",
        ref_kind="merchant_entity_id",
        ref_value="E_LP_REV",
        source_type="plaid",
        provider_merchant_name=None,
        candidate_merchant_id="M_LP_R",
        confidence_score=0.5,
        match_signals={},
        decided_by="auto",
        actor="system",
        status="pending",
    )
    db.execute(
        "UPDATE app.merchant_link_decisions SET reversed_at = CURRENT_TIMESTAMP, "
        "reversed_by = 'user' WHERE decision_id = 'lp_reversed'"
    )

    result = r.load_pending()

    assert ("plaid", "E_LP_PEND") in result, "pending non-reversed must be in result"
    assert ("plaid", "E_LP_ACC") not in result, "accepted must not be in result"
    assert ("plaid", "E_LP_REV") not in result, "reversed pending must not be in result"


def test_harvest_skips_entity_with_pending_decision(db: Database) -> None:
    """harvest() does NOT auto-bind an entity that has a pending (under-review) decision.

    Entity E with a single merchant M in categorizations AND a pre-inserted
    pending merchant_link_decisions row for E must NOT be bound by harvest().
    The pending decision signals the entity is under review — auto-binding it
    would silently accept a match still awaiting user confirmation ("magic stays
    visible" violation).
    """
    _setup_bridge_table_with_entity(db)
    db.execute(
        "INSERT INTO core.bridge_merchant_entities VALUES ('txn_pend1', 'ent_pend', 'plaid', NULL)"
    )
    db.execute(
        """
        INSERT INTO app.transaction_categories (transaction_id, category_id, merchant_id)
        VALUES ('txn_pend1', ?, 'mPendMerchant')
        """,
        [ensure_category(db, "Shopping")],
    )
    r = MerchantResolver(db)
    # Pre-seed a pending decision for (plaid, ent_pend, mPendMerchant).
    r._decisions.insert(  # pyright: ignore[reportPrivateUsage]
        decision_id="d_pend1",
        ref_kind="merchant_entity_id",
        ref_value="ent_pend",
        source_type="plaid",
        provider_merchant_name=None,
        candidate_merchant_id="mPendMerchant",
        confidence_score=0.5,
        match_signals={},
        decided_by="auto",
        actor="system",
        status="pending",
    )

    _create_assigned_merchants(db)
    result = r.harvest()

    assert result.bound == 0, "pending entity must NOT be auto-bound"
    assert r._links.lookup("plaid", "ent_pend") is None, (  # pyright: ignore[reportPrivateUsage]
        "pending entity must remain unbound — leave it for review"
    )


def test_harvest_binds_entity_with_no_pending_or_rejected_decision(
    db: Database,
) -> None:
    """Control: single merchant E with NO pending/rejected decision IS bound.

    Preserves the existing harvest behavior when no pending decision exists.
    """
    _setup_bridge_table_with_entity(db)
    db.execute(
        "INSERT INTO core.bridge_merchant_entities VALUES "
        "('txn_ctrl1', 'ent_ctrl', 'plaid', NULL)"
    )
    db.execute(
        """
        INSERT INTO app.transaction_categories (transaction_id, category_id, merchant_id)
        VALUES ('txn_ctrl1', ?, 'mCtrlMerchant')
        """,
        [ensure_category(db, "Shopping")],
    )

    _create_assigned_merchants(db)
    result = MerchantResolver(db).harvest()

    assert result.bound == 1, "no-decision single-merchant entity must be bound"
    assert MerchantResolver(db)._links.lookup("plaid", "ent_ctrl") == "mCtrlMerchant"  # pyright: ignore[reportPrivateUsage]


# ---------------------------------------------------------------------------
# resolve() respects pending (under-review) entities — Gap #5
# ---------------------------------------------------------------------------


def test_resolve_skips_mint_when_entity_pending(
    db: Database, applier: MatchApplier
) -> None:
    """Entity pending (in pending set), no name match → outcome='none', no binding.

    A transaction reaching rung-4 (mint) while the entity is under review must
    NOT mint a new merchant — doing so would silently create an accepted binding
    while the user's review is still open, bypassing the review outcome
    ("magic stays visible" violation). Mirrors the guard already in harvest().
    """
    r = MerchantResolver(db)
    pending: set[tuple[str, str]] = {("plaid", "ent_pend_nomatch")}
    res = r.resolve(
        merchant_entity_id="ent_pend_nomatch",
        source_type="plaid",
        provider_merchant_name="Some Cafe",
        name_match=None,
        bindings={},
        rejected=set(),
        pending=pending,
        applier=applier,
    )
    assert res.outcome == "none", f"expected none, got {res.outcome!r}"
    assert res.merchant_id is None
    assert r._links.lookup("plaid", "ent_pend_nomatch") is None, (  # pyright: ignore[reportPrivateUsage]
        "pending entity must not be bound by rung-4 mint"
    )


def test_resolve_falls_through_to_propose_when_entity_pending_exact_match(
    db: Database, applier: MatchApplier
) -> None:
    """Entity pending + exact name match → outcome='proposed', NOT auto_bound.

    When the entity is under review and there is an exact name match, rung-2
    must fall through to the propose path (_propose dedup-guards against
    re-proposing) instead of auto-binding. The matched merchant id is still
    returned for categorization, but no accepted binding is written.
    """
    r = MerchantResolver(db)
    pending: set[tuple[str, str]] = {("plaid", "ent_pend_exact")}
    name_match = {"merchant_id": "mExactPend", "strength": "exact"}
    res = r.resolve(
        merchant_entity_id="ent_pend_exact",
        source_type="plaid",
        provider_merchant_name="Starbucks",
        name_match=name_match,
        bindings={},
        rejected=set(),
        pending=pending,
        applier=applier,
    )
    assert res.outcome == "proposed", f"expected proposed, got {res.outcome!r}"
    assert res.merchant_id == "mExactPend"
    assert r._links.lookup("plaid", "ent_pend_exact") is None, (  # pyright: ignore[reportPrivateUsage]
        "pending entity must not have an accepted binding written on exact match"
    )


def test_resolve_mints_when_entity_not_pending(
    db: Database, applier: MatchApplier
) -> None:
    """Control: entity NOT pending, no name match → mints normally (rung 4).

    Preserves current minting behavior when the pending set is empty, so the
    fix does not regress the happy path.
    """
    r = MerchantResolver(db)
    res = r.resolve(
        merchant_entity_id="ent_notpending",
        source_type="plaid",
        provider_merchant_name="New Cafe",
        name_match=None,
        bindings={},
        rejected=set(),
        pending=set(),
        applier=applier,
    )
    assert res.outcome == "minted", f"expected minted, got {res.outcome!r}"
    assert res.created is True
    assert res.merchant_id is not None


def test_harvest_conflict_carries_provider_name(db: Database) -> None:
    """harvest() conflict proposals carry provider_merchant_name from the bridge.

    When a harvest conflict is queued, _propose must receive the merchant_name
    from bridge_merchant_entities so the review queue shows the provider name
    rather than None.
    """
    _setup_bridge_table(db)

    # Same entity id, two different merchant_ids, with a merchant_name set.
    db.execute(
        "INSERT INTO core.bridge_merchant_entities VALUES "
        "('txn_pn1', 'ent_pn', 'plaid', 'Starbucks'), "
        "('txn_pn2', 'ent_pn', 'plaid', 'Starbucks')"
    )
    db.execute(
        """
        INSERT INTO app.transaction_categories (transaction_id, category_id, merchant_id)
        VALUES ('txn_pn1', ?, 'mf_x'),
               ('txn_pn2', ?, 'mf_y')
        """,
        [ensure_category(db, "Restaurants"), ensure_category(db, "Restaurants")],
    )

    r = MerchantResolver(db)
    _create_assigned_merchants(db)
    result = r.harvest()

    assert result.conflicts == 1
    pending = r._decisions.list_pending()  # pyright: ignore[reportPrivateUsage]
    pending_for_ent = [d for d in pending if d["ref_value"] == "ent_pn"]
    assert len(pending_for_ent) == 1
    assert pending_for_ent[0]["provider_merchant_name"] == "Starbucks", (
        "harvest conflict proposals must carry provider_merchant_name from the bridge"
    )


# ---------------------------------------------------------------------------
# resolve() in-batch pending cache (#6)
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# _propose() stamps correct confidence/match_reason from match strength (🔴)
# ---------------------------------------------------------------------------


def test_propose_exact_under_review_stamps_exact_confidence(
    db: Database, applier: MatchApplier
) -> None:
    """Exact-but-under-review proposal stamps confidence=1.0 / match_reason='exact_name'.

    Bug: before the fix, _propose hardcoded fuzzy confidence (0.5) regardless
    of match strength, so an exact match to a different candidate was mislabeled
    in app.merchant_link_decisions. This test FAILS before the fix.

    Trigger: entity E pending for candidate A; an exact name match arrives for
    a DIFFERENT candidate B → _decision_blocks_propose(E, B) is False → _propose
    is called for E→B. The inserted row must carry confidence=1.0 / 'exact_name'.
    """
    r = MerchantResolver(db)
    # Seed a pending decision for (plaid, E_exact_ur, A) — entity is under review.
    r._decisions.insert(  # pyright: ignore[reportPrivateUsage]
        decision_id="pre_A",
        ref_kind="merchant_entity_id",
        ref_value="E_exact_ur",
        source_type="plaid",
        provider_merchant_name="Starbucks",
        candidate_merchant_id="A",
        confidence_score=0.5,
        match_signals={"signal": "fuzzy_name", "value": "Starbucks"},
        decided_by="auto",
        actor="system",
        status="pending",
    )

    # Entity E is under review; exact match arrives for a DIFFERENT candidate B.
    name_match = {"merchant_id": "B", "strength": "exact"}
    pending: set[tuple[str, str]] = {("plaid", "E_exact_ur")}

    r.resolve(
        merchant_entity_id="E_exact_ur",
        source_type="plaid",
        provider_merchant_name="Starbucks",
        name_match=name_match,
        bindings={},
        rejected=set(),
        pending=pending,
        applier=applier,
    )

    all_pending = r._decisions.list_pending()  # pyright: ignore[reportPrivateUsage]
    decision_for_b = [
        d
        for d in all_pending
        if d["ref_value"] == "E_exact_ur" and d["candidate_merchant_id"] == "B"
    ]
    assert len(decision_for_b) == 1, (
        "Expected exactly one pending decision for candidate B"
    )
    row = decision_for_b[0]
    assert float(row["confidence_score"]) == 1.0, (
        f"Exact-match proposal must stamp confidence=1.0; got {row['confidence_score']}"
    )
    assert row["match_reason"] == "exact_name", (
        f"Exact-match proposal must stamp match_reason='exact_name'; got {row['match_reason']!r}"
    )


def test_propose_fuzzy_under_review_stamps_fuzzy_confidence(
    db: Database, applier: MatchApplier
) -> None:
    """Control: fuzzy under-review proposal still stamps confidence=0.5 / 'fuzzy_name'."""
    r = MerchantResolver(db)
    r._decisions.insert(  # pyright: ignore[reportPrivateUsage]
        decision_id="pre_A2",
        ref_kind="merchant_entity_id",
        ref_value="E_fuzzy_ur",
        source_type="plaid",
        provider_merchant_name="Coffee Co",
        candidate_merchant_id="A2",
        confidence_score=0.5,
        match_signals={"signal": "fuzzy_name", "value": "Coffee Co"},
        decided_by="auto",
        actor="system",
        status="pending",
    )

    name_match = {"merchant_id": "B2", "strength": "fuzzy"}
    pending: set[tuple[str, str]] = {("plaid", "E_fuzzy_ur")}

    r.resolve(
        merchant_entity_id="E_fuzzy_ur",
        source_type="plaid",
        provider_merchant_name="Coffee Co",
        name_match=name_match,
        bindings={},
        rejected=set(),
        pending=pending,
        applier=applier,
    )

    all_pending = r._decisions.list_pending()  # pyright: ignore[reportPrivateUsage]
    decision_for_b2 = [
        d
        for d in all_pending
        if d["ref_value"] == "E_fuzzy_ur" and d["candidate_merchant_id"] == "B2"
    ]
    assert len(decision_for_b2) == 1
    row = decision_for_b2[0]
    assert float(row["confidence_score"]) == 0.5, (
        f"Fuzzy proposal must stamp confidence=0.5; got {row['confidence_score']}"
    )
    assert row["match_reason"] == "fuzzy_name", (
        f"Fuzzy proposal must stamp match_reason='fuzzy_name'; got {row['match_reason']!r}"
    )


def test_resolve_updates_pending_cache_after_proposing(
    db: Database, applier: MatchApplier
) -> None:
    """resolve() adds (source_type, entity_id) to pending after rung-3 propose.

    When a fuzzy match proposes a new decision, the shared ``pending`` set must
    be updated so a later call in the same batch with the same entity id (and
    no name match this time) sees it as under review and returns outcome='none'
    instead of minting a new merchant.

    Verifies the in-batch cache mutation (#6 fix): without it the second call
    reaches rung-4 and mints despite the entity already being under review.
    """
    r = MerchantResolver(db)
    shared_pending: set[tuple[str, str]] = set()
    name_match = {"merchant_id": "mFuzzyBatch", "strength": "fuzzy"}

    # Call 1: fuzzy match → proposes, returns outcome='proposed'.
    res1 = r.resolve(
        merchant_entity_id="ent_batch",
        source_type="plaid",
        provider_merchant_name="Cafe Batch",
        name_match=name_match,
        bindings={},
        rejected=set(),
        pending=shared_pending,
        applier=applier,
    )
    assert res1.outcome == "proposed", f"expected proposed, got {res1.outcome!r}"
    assert res1.merchant_id == "mFuzzyBatch"
    # After call 1, the shared pending set must contain the entity.
    assert ("plaid", "ent_batch") in shared_pending, (
        "resolve() must add (source_type, entity_id) to pending after proposing"
    )

    # Call 2: same entity, NO name match, same shared pending set.
    # Must return outcome='none' — entity is now under review, not eligible for mint.
    res2 = r.resolve(
        merchant_entity_id="ent_batch",
        source_type="plaid",
        provider_merchant_name="Cafe Batch",
        name_match=None,
        bindings={},
        rejected=set(),
        pending=shared_pending,
        applier=applier,
    )
    assert res2.outcome == "none", (
        f"expected none (entity under review), got {res2.outcome!r}"
    )
    assert res2.merchant_id is None, (
        "second call must NOT mint — entity is under review in the same batch"
    )


# ---------------------------------------------------------------------------
# harvest() binds from core, not prep (MB-53)
# ---------------------------------------------------------------------------


def test_harvest_binds_from_core_bridge_without_prep(db: Database) -> None:
    """harvest() sources its entity observations from core.bridge_merchant_entities.

    MB-53: ``core.bridge_merchant_entities`` is internal to the pipeline and
    free to change shape without notice, so harvest must bind to the licensed
    core bridge instead. With no ``prep`` schema at all, the pre-migration
    harvest hits its CatalogException guard and returns MerchantLinksRunPayload(0, 0).
    """
    db.execute("CREATE SCHEMA IF NOT EXISTS core")
    db.execute(
        "CREATE TABLE IF NOT EXISTS core.bridge_merchant_entities ("
        "  transaction_id VARCHAR PRIMARY KEY, "
        "  merchant_entity_id VARCHAR, "
        "  merchant_entity_source_type VARCHAR, "
        "  source_merchant_name VARCHAR"
        ")"
    )
    db.execute(
        "INSERT INTO core.bridge_merchant_entities VALUES "
        "('txn_core_h1', 'ent_core_h', 'plaid', 'Example Cafe'), "
        "('txn_core_h2', 'ent_core_h', 'plaid', 'Example Cafe')"
    )
    db.execute(
        """
        INSERT INTO app.transaction_categories (transaction_id, category_id, merchant_id)
        VALUES ('txn_core_h1', ?, 'm_core_h'),
               ('txn_core_h2', ?, 'm_core_h')
        """,
        [ensure_category(db, "Shopping"), ensure_category(db, "Shopping")],
    )

    _create_assigned_merchants(db)
    result = MerchantResolver(db).harvest()

    assert result == MerchantLinksRunPayload(bound=1, conflicts=0)


# ---------------------------------------------------------------------------
# An undone link is asked about, not remade (MB-398)
# ---------------------------------------------------------------------------


def _seed_categorized_entity(db: Database) -> None:
    """One categorized transaction carrying entity ``ent_u`` for merchant ``mU``."""
    _setup_bridge_table_with_entity(db)
    db.execute(
        "INSERT INTO core.bridge_merchant_entities "
        "VALUES ('txn_u', 'ent_u', 'plaid', 'Example Shop')"
    )
    db.execute(
        """
        INSERT INTO app.transaction_categories (transaction_id, category_id, merchant_id)
        VALUES ('txn_u', ?, 'mU')
        """,
        [ensure_category(db, "Shopping")],
    )
    db.execute(
        "INSERT INTO app.user_merchants (merchant_id, canonical_name, match_type, created_by) "
        "VALUES ('mU', 'Example Shop', 'oneOf', 'user')"
    )


def _link_by_harvest(db: Database, applier: MatchApplier) -> None:
    MerchantResolver(db).harvest()


def _link_by_exact_name(db: Database, applier: MatchApplier) -> None:
    r = MerchantResolver(db)
    res = r.resolve(
        merchant_entity_id="ent_u",
        source_type="plaid",
        provider_merchant_name="Example Shop",
        name_match={"merchant_id": "mU", "strength": "exact"},
        bindings=r.load_bindings(),
        rejected=r.load_rejected(),
        pending=r.load_pending(),
        applier=applier,
    )
    # The transaction keeps its merchant whether or not the id is linked.
    assert res.merchant_id == "mU"


def _linked_to(db: Database) -> str | None:
    return MerchantLinksRepo(db).lookup("plaid", "ent_u")


def _pending(db: Database) -> list[tuple[str, str]]:
    return [
        (row["candidate_merchant_id"], row["match_reason"])
        for row in MerchantLinkDecisionsRepo(db).list_pending()
    ]


_LINKERS = pytest.mark.parametrize(
    "link", [_link_by_harvest, _link_by_exact_name], ids=["harvest", "exact-name"]
)


def _link_and_undo(
    db: Database,
    applier: MatchApplier,
    link: Callable[[Database, MatchApplier], None],
) -> str:
    """Link automatically, undo it, and return the undo's operation id."""
    _seed_categorized_entity(db)
    with operation() as linking:
        link(db, applier)
    assert _linked_to(db) == "mU"
    undo = UndoService(db).undo(linking, actor="cli")
    assert _linked_to(db) is None
    return undo.undo_operation_id


@_LINKERS
def test_undone_link_is_queued_once_instead_of_remade(
    db: Database,
    applier: MatchApplier,
    link: Callable[[Database, MatchApplier], None],
) -> None:
    _link_and_undo(db, applier, link)

    for run in (link, link, _link_by_harvest, _link_by_exact_name):
        run(db, applier)

    assert _linked_to(db) is None
    assert _pending(db) == [("mU", "link_was_undone")]


@_LINKERS
def test_undone_link_can_be_accepted_from_the_queue(
    db: Database,
    applier: MatchApplier,
    link: Callable[[Database, MatchApplier], None],
) -> None:
    _link_and_undo(db, applier, link)
    link(db, applier)
    [decision] = MerchantLinkDecisionsRepo(db).list_pending()

    MerchantLinksService(db).set(decision["decision_id"], target_merchant_id="mU")
    link(db, applier)

    assert _linked_to(db) == "mU"
    assert _pending(db) == []


def test_undone_link_rejected_from_the_queue_is_not_asked_again(
    db: Database, applier: MatchApplier
) -> None:
    _link_and_undo(db, applier, _link_by_harvest)
    _link_by_harvest(db, applier)
    [decision] = MerchantLinkDecisionsRepo(db).list_pending()

    MerchantLinksService(db).set(decision["decision_id"], target_merchant_id=None)
    _link_by_harvest(db, applier)

    assert _linked_to(db) is None
    assert _pending(db) == []


@_LINKERS
def test_undoing_the_undo_restores_the_link_for_good(
    db: Database,
    applier: MatchApplier,
    link: Callable[[Database, MatchApplier], None],
) -> None:
    undo_operation = _link_and_undo(db, applier, link)

    UndoService(db).undo(undo_operation, actor="cli")
    link(db, applier)

    assert _linked_to(db) == "mU"
    assert _pending(db) == []


def test_undone_link_does_not_stop_a_different_merchant(
    db: Database, applier: MatchApplier
) -> None:
    _link_and_undo(db, applier, _link_by_harvest)
    db.execute("UPDATE app.transaction_categories SET merchant_id = 'mOther'")
    _create_assigned_merchants(db)

    _link_by_harvest(db, applier)

    assert _linked_to(db) == "mOther"
