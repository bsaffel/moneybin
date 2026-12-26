"""Tests for ``SecurityLinksService`` — merge accept/reject.

Accept is the app-state cascade for a provisional-security merge: repoint every
accepted provider ref onto the survivor, migrate ``app.lot_selections`` (whose
``lot_id`` hashes ``security_id``), auto-reject sibling candidates, delete the
provisional catalog row — all in ONE transaction. An unremappable selection
blocks the merge rather than silently downgrading a specific-ID election to FIFO.

Core tables do not exist in a unit-test DB, so fixtures provide complete ledger
inputs for the selection replay and materialized lot identities for the remap.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.investments.cost_basis import compute_lot_id
from moneybin.investments.identity import manual_identity_sql
from moneybin.metrics.registry import SECURITY_LINK_REVIEW_PENDING
from moneybin.repositories.lot_selections_repo import LotSelectionsRepo
from moneybin.repositories.securities_repo import SecuritiesRepo
from moneybin.repositories.security_link_decisions_repo import SecurityLinkDecisionsRepo
from moneybin.repositories.security_links_repo import SecurityLinksRepo
from moneybin.repositories.security_price_repo import SecurityPriceRepo
from moneybin.services.mutation_context import operation
from moneybin.services.security_links_service import (
    SecurityLinkAcceptImpact,
    SecurityLinksService,
)
from moneybin.services.undo_service import UndoService
from tests.moneybin.db_helpers import (
    CORE_FCT_INVESTMENT_LOTS_DDL,
    CORE_FCT_INVESTMENT_TRANSACTIONS_DDL,
)

_REF_VALUE = "sec_1"
_REF_KIND = "plaid_security_id"


def create_core_tables(db: Database) -> None:
    db.execute("CREATE SCHEMA IF NOT EXISTS core")
    db.execute(CORE_FCT_INVESTMENT_LOTS_DDL)
    db.execute(CORE_FCT_INVESTMENT_TRANSACTIONS_DDL)


def _mint(db: Database, *, name: str, created_by: str) -> str:
    event = SecuritiesRepo(db).upsert(
        security_id=None,
        name=name,
        security_type="etf",
        created_by=created_by,
        actor="system" if created_by == "plaid" else "cli",
    )
    assert event.target_id is not None
    return event.target_id


def add_lot(
    db: Database,
    *,
    security_id: str,
    account_id: str = "acc_1",
    acquisition_date: date = date(2024, 3, 1),
    source_transaction_id: str = "itx_buy",
) -> str:
    lot_id = compute_lot_id(
        account_id, security_id, acquisition_date, source_transaction_id
    )
    db.execute(
        "INSERT INTO core.fct_investment_lots (lot_id, account_id, security_id, acquisition_date, source_transaction_id) VALUES (?, ?, ?, ?, ?)",
        [lot_id, account_id, security_id, acquisition_date, source_transaction_id],
    )
    db.execute(
        """INSERT INTO core.fct_investment_transactions
        (investment_transaction_id, account_id, security_id, trade_date, type, quantity, amount, currency_code)
        VALUES (?, ?, ?, ?, 'buy', 100, -10000, 'USD')""",
        [source_transaction_id, account_id, security_id, acquisition_date],
    )
    return lot_id


def add_disposal(db: Database, txn_id: str, security_id: str) -> None:
    db.execute(
        """INSERT INTO core.fct_investment_transactions
        (investment_transaction_id, security_id, account_id, trade_date, type, quantity, amount, currency_code)
        VALUES (?, ?, 'acc_1', DATE '2024-06-01', 'sell', -10, 1000, 'USD')""",
        [txn_id, security_id],
    )


def add_manual_event(
    db: Database, *, security_id: str, source_transaction_id: str = "manual_buy"
) -> str:
    """Hand-record an off-platform buy against ``security_id``.

    ``investments record --security ...`` resolves free text against the whole
    of ``app.securities`` — nothing restricts it to ``created_by='user'`` rows —
    so a manual event can legitimately reference a plaid-minted catalog row.
    """
    db.execute(
        """
        INSERT INTO raw.manual_investment_transactions (
            source_transaction_id, import_id, account_id, security_id,
            security_ref, type, trade_date, quantity, price, amount, created_by,
            investment_transaction_id
        ) VALUES (?, 'imp_1', 'acc_1', ?, 'VTI', 'buy', DATE '2024-05-01',
                  10, 100, -1000, 'cli', ?)
        """,
        [source_transaction_id, security_id, source_transaction_id],
    )
    create_core_tables(db)
    db.execute(
        """INSERT INTO core.fct_investment_transactions
        (investment_transaction_id, account_id, security_id, type, trade_date, quantity, price, amount, currency_code)
        VALUES (?, 'acc_1', ?, 'buy', DATE '2024-05-01', 10, 100, -1000, 'USD')""",
        [source_transaction_id, security_id],
    )
    return source_transaction_id


def _manual_security_id(
    db: Database, source_transaction_id: str = "manual_buy"
) -> str | None:
    row = db.execute(
        f"SELECT security_id FROM ({manual_identity_sql()}) AS identity "  # noqa: S608  # fixed repository query
        "WHERE source_transaction_id = ?",
        [source_transaction_id],
    ).fetchone()
    return None if row is None else row[0]


def _accepted_binding(
    db: Database,
    ref_value: str = _REF_VALUE,
    *,
    ref_kind: str = _REF_KIND,
    source_type: str = "plaid",
) -> str | None:
    return SecurityLinksRepo(db).lookup(
        ref_kind=ref_kind, ref_value=ref_value, source_type=source_type
    )


def _security_exists(db: Database, security_id: str) -> bool:
    row = db.execute(
        "SELECT COUNT(*) FROM app.securities WHERE security_id = ?", [security_id]
    ).fetchone()
    return row is not None and row[0] == 1


@pytest.fixture
def merge_setup(db: Database) -> dict[str, str]:
    """Provisional (plaid-minted) security bound to ``sec_1``, proposed to merge."""
    create_core_tables(db)
    survivor = _mint(db, name="Vanguard Total Stock Market ETF", created_by="user")
    provisional = _mint(db, name="Vanguard Total Stock Mkt ETF", created_by="plaid")
    SecurityLinksRepo(db).insert(
        security_id=provisional,
        ref_kind=_REF_KIND,
        ref_value=_REF_VALUE,
        source_type="plaid",
        decided_by="auto",
        actor="system",
    )
    event = SecurityLinkDecisionsRepo(db).insert(
        ref_kind=_REF_KIND,
        ref_value=_REF_VALUE,
        source_type="plaid",
        candidate_security_id=survivor,
        actor="system",
    )
    assert event.target_id is not None
    return {
        "survivor": survivor,
        "provisional": provisional,
        "decision_id": event.target_id,
    }


# ---------------------------------------------------------- accept impact


def test_accept_impact_counts_every_row_the_merge_will_mutate(
    db: Database, merge_setup: dict[str, str]
) -> None:
    provisional = merge_setup["provisional"]
    SecurityLinksRepo(db).insert(
        security_id=provisional,
        ref_kind="institution_security_id",
        ref_value="ins_1|VTI",
        source_type="plaid",
        decided_by="auto",
        actor="system",
    )
    sibling_target = _mint(db, name="Vanguard Total Market Index", created_by="user")
    SecurityLinkDecisionsRepo(db).insert(
        ref_kind=_REF_KIND,
        ref_value=_REF_VALUE,
        source_type="plaid",
        candidate_security_id=sibling_target,
        actor="system",
    )
    old_lot = add_lot(db, security_id=provisional)
    add_disposal(db, "itx_sell", provisional)
    LotSelectionsRepo(db).set_for_disposal(
        investment_transaction_id="itx_sell",
        selections=[(old_lot, Decimal("5"))],
        actor="cli",
    )
    add_manual_event(db, security_id=provisional)
    _mark(db, provisional)

    impact = SecurityLinksService(db).accept_impact(
        merge_setup["decision_id"],
        into=merge_setup["survivor"],
    )

    assert impact.provisional_security_id == provisional
    assert impact.candidate_security_id == merge_setup["survivor"]
    assert impact.blast_radius == {
        "securities": 2,
        "security_links": 2,
        "security_link_decisions": 2,
        "lot_selections": 1,
        "manual_investment_transactions": 1,
        "security_price_overrides": 1,
    }


def test_accept_verifier_receives_live_impact_and_failure_rolls_back(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """Verification sees live merge state before any cascade write."""
    verified = False

    def refuse(impact: SecurityLinkAcceptImpact) -> None:
        nonlocal verified
        verified = True
        assert impact.blast_radius == {
            "securities": 2,
            "security_links": 1,
            "security_link_decisions": 1,
            "lot_selections": 0,
            "manual_investment_transactions": 0,
            "security_price_overrides": 0,
        }
        decision = SecurityLinkDecisionsRepo(db).fetch_by_id(merge_setup["decision_id"])
        assert decision is not None and decision["status"] == "pending"
        assert _accepted_binding(db) == merge_setup["provisional"]
        assert _security_exists(db, merge_setup["provisional"])
        raise UserError("Confirmation mismatch", code="mutation_confirmation_mismatch")

    with pytest.raises(UserError, match="Confirmation mismatch"):
        SecurityLinksService(db).accept_merge(
            merge_setup["decision_id"],
            into=merge_setup["survivor"],
            verify_accept=refuse,
        )

    assert verified
    decision = SecurityLinkDecisionsRepo(db).fetch_by_id(merge_setup["decision_id"])
    assert decision is not None and decision["status"] == "pending"
    assert _accepted_binding(db) == merge_setup["provisional"]
    assert _security_exists(db, merge_setup["provisional"])


# ---------------------------------------------------------------- accept


def test_accept_rebinds_deletes_and_accepts(
    db: Database, merge_setup: dict[str, str]
) -> None:
    SecurityLinksService(db).accept_merge(
        merge_setup["decision_id"], into=merge_setup["survivor"]
    )

    assert _accepted_binding(db) == merge_setup["survivor"]
    assert not _security_exists(db, merge_setup["provisional"])
    assert _security_exists(db, merge_setup["survivor"])
    assert SecurityLinkDecisionsRepo(db).count_pending() == 0
    decision = SecurityLinkDecisionsRepo(db).fetch_by_id(merge_setup["decision_id"])
    assert decision is not None
    assert decision["status"] == "accepted"
    assert decision["decided_by"] == "user"


def test_accept_repoints_every_accepted_ref(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """The institution ref rides along — leaving it on a deleted security orphans it."""
    SecurityLinksRepo(db).insert(
        security_id=merge_setup["provisional"],
        ref_kind="institution_security_id",
        ref_value="ins_1|VTI",
        source_type="plaid",
        decided_by="auto",
        actor="system",
    )

    SecurityLinksService(db).accept_merge(
        merge_setup["decision_id"], into=merge_setup["survivor"]
    )

    assert _accepted_binding(db) == merge_setup["survivor"]
    assert (
        SecurityLinksRepo(db).lookup(
            ref_kind="institution_security_id",
            ref_value="ins_1|VTI",
            source_type="plaid",
        )
        == merge_setup["survivor"]
    )
    orphaned = db.execute(
        "SELECT COUNT(*) FROM app.security_links "
        "WHERE security_id = ? AND status = 'accepted'",
        [merge_setup["provisional"]],
    ).fetchone()
    assert orphaned is not None and orphaned[0] == 0


@pytest.mark.parametrize("disposal_type", ["sell", "transfer_out"])
def test_accept_migrates_lot_selection(
    db: Database, merge_setup: dict[str, str], disposal_type: str
) -> None:
    provisional = merge_setup["provisional"]
    old_lot = add_lot(db, security_id=provisional)
    add_disposal(db, "itx_sell", provisional)
    db.execute(
        """UPDATE core.fct_investment_transactions
        SET type = ?, amount = CASE WHEN ? = 'transfer_out' THEN NULL ELSE amount END
        WHERE investment_transaction_id = 'itx_sell'""",
        [disposal_type, disposal_type],
    )
    LotSelectionsRepo(db).set_for_disposal(
        investment_transaction_id="itx_sell",
        selections=[(old_lot, Decimal("5"))],
        actor="cli",
    )

    SecurityLinksService(db).accept_merge(
        merge_setup["decision_id"], into=merge_setup["survivor"]
    )

    new_lot = compute_lot_id(
        "acc_1", merge_setup["survivor"], date(2024, 3, 1), "itx_buy"
    )
    assert LotSelectionsRepo(db).list_for_disposal("itx_sell") == [
        (new_lot, Decimal("5"))
    ]


def test_accept_merge_is_fully_undoable(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """The real path: a merge that migrated a lot selection undoes as one unit.

    Wraps ``accept_merge`` in ``operation()`` — exactly what the future CLI/MCP
    seam does — so every child write shares one operation_id, then reverses it
    through ``UndoService`` the way an agent would. Proves the whole cascade
    (decision, links, lot selection, catalog row) is undoable together, not
    just that each repo's ``undo_event`` works in isolation.
    """
    provisional, survivor = merge_setup["provisional"], merge_setup["survivor"]
    old_lot = add_lot(db, security_id=provisional)
    add_disposal(db, "itx_sell", provisional)
    LotSelectionsRepo(db).set_for_disposal(
        investment_transaction_id="itx_sell",
        selections=[(old_lot, Decimal("5"))],
        actor="cli",
    )

    with operation() as op:
        SecurityLinksService(db).accept_merge(
            merge_setup["decision_id"], into=merge_setup["survivor"]
        )

    # Sanity: the merge actually applied before we undo it.
    new_lot = compute_lot_id("acc_1", survivor, date(2024, 3, 1), "itx_buy")
    assert LotSelectionsRepo(db).list_for_disposal("itx_sell") == [
        (new_lot, Decimal("5"))
    ]

    UndoService(db).undo(op, actor="cli")

    assert _security_exists(db, provisional)
    assert _accepted_binding(db) == provisional
    decision = SecurityLinkDecisionsRepo(db).fetch_by_id(merge_setup["decision_id"])
    assert decision is not None and decision["status"] == "pending"
    assert LotSelectionsRepo(db).list_for_disposal("itx_sell") == [
        (old_lot, Decimal("5"))
    ]


def test_accept_refuses_colliding_acquisition_identities(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """Duplicate acquisition ledger identities cannot prove a complete lot map."""
    provisional, survivor = merge_setup["provisional"], merge_setup["survivor"]
    prov_lot = add_lot(db, security_id=provisional, source_transaction_id="itx_dup")
    surv_lot = add_lot(db, security_id=survivor, source_transaction_id="itx_dup")
    assert compute_lot_id("acc_1", survivor, date(2024, 3, 1), "itx_dup") == surv_lot
    add_disposal(db, "itx_sell", provisional)
    LotSelectionsRepo(db).set_for_disposal(
        investment_transaction_id="itx_sell",
        selections=[(prov_lot, Decimal("3")), (surv_lot, Decimal("4"))],
        actor="cli",
    )

    before = LotSelectionsRepo(db).list_for_disposal("itx_sell")
    with pytest.raises(UserError, match="selection"):
        SecurityLinksService(db).accept_merge(
            merge_setup["decision_id"], into=merge_setup["survivor"]
        )
    assert LotSelectionsRepo(db).list_for_disposal("itx_sell") == before
    assert _accepted_binding(db) == provisional


def test_accept_preserves_untouched_selections_in_a_migrated_disposal(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """A same-disposal selection already on the survivor survives the replace.

    ``set_for_disposal`` replaces the WHOLE set for a disposal — rewriting it
    with only the remapped rows would silently drop the others.
    """
    provisional, survivor = merge_setup["provisional"], merge_setup["survivor"]
    prov_lot = add_lot(db, security_id=provisional)
    surv_lot = add_lot(
        db, security_id=survivor, source_transaction_id="itx_buy_survivor"
    )
    add_disposal(db, "itx_sell", provisional)
    LotSelectionsRepo(db).set_for_disposal(
        investment_transaction_id="itx_sell",
        selections=[(prov_lot, Decimal("5")), (surv_lot, Decimal("2"))],
        actor="cli",
    )

    SecurityLinksService(db).accept_merge(
        merge_setup["decision_id"], into=merge_setup["survivor"]
    )

    remapped = compute_lot_id("acc_1", survivor, date(2024, 3, 1), "itx_buy")
    assert sorted(LotSelectionsRepo(db).list_for_disposal("itx_sell")) == sorted([
        (remapped, Decimal("5")),
        (surv_lot, Decimal("2")),
    ])


def test_accept_auto_rejects_sibling_decisions(
    db: Database, merge_setup: dict[str, str]
) -> None:
    other = _mint(db, name="Vanguard Total Market Index", created_by="user")
    sibling = SecurityLinkDecisionsRepo(db).insert(
        ref_kind=_REF_KIND,
        ref_value=_REF_VALUE,
        source_type="plaid",
        candidate_security_id=other,
        actor="system",
    )
    assert sibling.target_id is not None
    # A pending decision for a DIFFERENT ref must not be swept up.
    unrelated = SecurityLinkDecisionsRepo(db).insert(
        ref_kind=_REF_KIND,
        ref_value="sec_2",
        source_type="plaid",
        candidate_security_id=other,
        actor="system",
    )
    assert unrelated.target_id is not None

    SecurityLinksService(db).accept_merge(
        merge_setup["decision_id"], into=merge_setup["survivor"]
    )

    repo = SecurityLinkDecisionsRepo(db)
    sibling_row = repo.fetch_by_id(sibling.target_id)
    assert sibling_row is not None and sibling_row["status"] == "rejected"
    unrelated_row = repo.fetch_by_id(unrelated.target_id)
    assert unrelated_row is not None and unrelated_row["status"] == "pending"
    assert repo.count_pending() == 1


def test_accept_audit_chain_shares_one_parent(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """Every child write carries the decision-update's audit id as parent."""
    provisional = merge_setup["provisional"]
    old_lot = add_lot(db, security_id=provisional)
    add_disposal(db, "itx_sell", provisional)
    LotSelectionsRepo(db).set_for_disposal(
        investment_transaction_id="itx_sell",
        selections=[(old_lot, Decimal("5"))],
        actor="cli",
    )

    SecurityLinksService(db).accept_merge(
        merge_setup["decision_id"], into=merge_setup["survivor"]
    )

    parent = db.execute(
        """
        SELECT audit_id FROM app.audit_log
        WHERE action = 'security_link_decision.update_status' AND target_id = ?
        """,
        [merge_setup["decision_id"]],
    ).fetchone()
    assert parent is not None
    children = db.execute(
        """
        SELECT action FROM app.audit_log
        WHERE parent_audit_id = ?
        ORDER BY action
        """,
        [parent[0]],
    ).fetchall()
    actions = {row[0] for row in children}
    assert {
        "lot_selections.set",
        "security_link.repoint",
        "securities.delete",
    } <= actions


# ------------------------------------------------- manual-ledger cascade


def test_manual_merge_routes_identity_without_changing_source_observation(
    db: Database, merge_setup: dict[str, str]
) -> None:
    add_manual_event(db, security_id=merge_setup["provisional"])
    before = db.execute("SELECT * FROM raw.manual_investment_transactions").fetchall()
    with operation() as merge_op:
        SecurityLinksService(db).accept_merge(
            merge_setup["decision_id"], into=merge_setup["survivor"]
        )
    assert (
        db.execute("SELECT * FROM raw.manual_investment_transactions").fetchall()
        == before
    )
    assert (
        _accepted_binding(
            db,
            "manual_buy",
            ref_kind="manual_investment_transaction_id",
            source_type="manual",
        )
        == merge_setup["survivor"]
    )
    undo = UndoService(db).undo(merge_op, actor="cli")
    assert (
        db.execute("SELECT * FROM raw.manual_investment_transactions").fetchall()
        == before
    )
    assert (
        _accepted_binding(
            db,
            "manual_buy",
            ref_kind="manual_investment_transaction_id",
            source_type="manual",
        )
        is None
    )
    UndoService(db).undo(undo.undo_operation_id, actor="cli")
    assert (
        db.execute("SELECT * FROM raw.manual_investment_transactions").fetchall()
        == before
    )
    assert (
        _accepted_binding(
            db,
            "manual_buy",
            ref_kind="manual_investment_transaction_id",
            source_type="manual",
        )
        == merge_setup["survivor"]
    )


def test_accept_repoints_manual_ledger_rows_onto_survivor(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """A manual observation resolves to the survivor through its accepted Link."""
    add_manual_event(db, security_id=merge_setup["provisional"])

    SecurityLinksService(db).accept_merge(
        merge_setup["decision_id"], into=merge_setup["survivor"]
    )

    assert _manual_security_id(db) == merge_setup["survivor"]


def test_manual_repoint_undoes_with_the_rest_of_the_merge(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """The manual repoint rides the merge's operation_id — a partial undo is a defect."""
    add_manual_event(db, security_id=merge_setup["provisional"])

    with operation() as op:
        SecurityLinksService(db).accept_merge(
            merge_setup["decision_id"], into=merge_setup["survivor"]
        )
    assert _manual_security_id(db) == merge_setup["survivor"]

    UndoService(db).undo(op, actor="cli")

    assert _manual_security_id(db) == merge_setup["provisional"]


def test_accept_leaves_manual_rows_on_other_securities_alone(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """Only rows referencing the provisional move — a repoint is not a table sweep."""
    other = _mint(db, name="Apple Inc.", created_by="user")
    add_manual_event(db, security_id=other, source_transaction_id="manual_other")

    SecurityLinksService(db).accept_merge(
        merge_setup["decision_id"], into=merge_setup["survivor"]
    )

    assert _manual_security_id(db, "manual_other") == other


# ---------------------------------------------------------------- redo


def test_undo_of_a_merge_is_itself_undoable(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """Redo: undoing the undo re-applies the whole merge.

    The undo engine replays rows in reverse, so the re-insert of the survivor's
    link runs before the old link is put back to 'reversed'. That transient
    violates the at-most-one-accepted-binding invariant even though the final
    state does not — the redo must not trip on it.
    """
    provisional, survivor = merge_setup["provisional"], merge_setup["survivor"]
    old_lot = add_lot(db, security_id=provisional)
    add_disposal(db, "itx_sell", provisional)
    LotSelectionsRepo(db).set_for_disposal(
        investment_transaction_id="itx_sell",
        selections=[(old_lot, Decimal("5"))],
        actor="cli",
    )
    add_manual_event(db, security_id=provisional)

    with operation() as op:
        SecurityLinksService(db).accept_merge(merge_setup["decision_id"], into=survivor)
    undone = UndoService(db).undo(op, actor="cli")

    UndoService(db).undo(undone.undo_operation_id, actor="cli")

    new_lot = compute_lot_id("acc_1", survivor, date(2024, 3, 1), "itx_buy")
    assert _accepted_binding(db) == survivor
    assert not _security_exists(db, provisional)
    assert _manual_security_id(db) == survivor
    assert LotSelectionsRepo(db).list_for_disposal("itx_sell") == [
        (new_lot, Decimal("5"))
    ]
    decision = SecurityLinkDecisionsRepo(db).fetch_by_id(merge_setup["decision_id"])
    assert decision is not None and decision["status"] == "accepted"


# ---------------------------------------------------------------- block


def test_unremappable_selection_blocks_merge(
    db: Database, merge_setup: dict[str, str]
) -> None:
    add_disposal(db, "itx_sell", merge_setup["provisional"])
    LotSelectionsRepo(db).set_for_disposal(
        investment_transaction_id="itx_sell",
        selections=[("lot_gone000000", Decimal("5"))],
        actor="cli",
    )

    with pytest.raises(UserError, match="cannot be deterministically remapped"):
        SecurityLinksService(db).accept_merge(
            merge_setup["decision_id"], into=merge_setup["survivor"]
        )

    # Nothing changed: binding still on the provisional, decision still pending,
    # provisional catalog row intact, selection untouched.
    assert _accepted_binding(db) == merge_setup["provisional"]
    assert SecurityLinkDecisionsRepo(db).count_pending() == 1
    assert _security_exists(db, merge_setup["provisional"])
    assert LotSelectionsRepo(db).list_for_disposal("itx_sell") == [
        ("lot_gone000000", Decimal("5"))
    ]


def test_selection_on_a_third_securitys_lot_blocks_merge(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """A resolvable lot_id on an unrelated security is still unremappable.

    The disposal re-keys onto the survivor; a lot from a third security never
    lands in the survivor's pool, so the election would silently become FIFO.
    """
    third = _mint(db, name="Some Other Fund", created_by="user")
    foreign_lot = add_lot(db, security_id=third)
    add_disposal(db, "itx_sell", merge_setup["provisional"])
    LotSelectionsRepo(db).set_for_disposal(
        investment_transaction_id="itx_sell",
        selections=[(foreign_lot, Decimal("5"))],
        actor="cli",
    )

    with pytest.raises(UserError, match="cannot be deterministically remapped"):
        SecurityLinksService(db).accept_merge(
            merge_setup["decision_id"], into=merge_setup["survivor"]
        )

    assert _accepted_binding(db) == merge_setup["provisional"]
    assert SecurityLinkDecisionsRepo(db).count_pending() == 1


def test_accept_blocks_when_core_absent_and_selections_exist(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """Without core, remappability is unverifiable — refuse rather than guess."""
    db.execute("DROP TABLE core.fct_investment_lots")
    db.execute("DROP TABLE core.fct_investment_transactions")
    LotSelectionsRepo(db).set_for_disposal(
        investment_transaction_id="itx_sell",
        selections=[("lot_abcdef0000", Decimal("5"))],
        actor="cli",
    )

    with pytest.raises(UserError, match="not been materialized"):
        SecurityLinksService(db).accept_merge(
            merge_setup["decision_id"], into=merge_setup["survivor"]
        )

    assert _accepted_binding(db) == merge_setup["provisional"]
    assert SecurityLinkDecisionsRepo(db).count_pending() == 1


def test_accept_proceeds_when_core_absent_and_no_selections(
    db: Database, merge_setup: dict[str, str]
) -> None:
    db.execute("DROP TABLE core.fct_investment_lots")
    db.execute("DROP TABLE core.fct_investment_transactions")

    SecurityLinksService(db).accept_merge(
        merge_setup["decision_id"], into=merge_setup["survivor"]
    )

    assert _accepted_binding(db) == merge_setup["survivor"]
    assert not _security_exists(db, merge_setup["provisional"])


# ---------------------------------------------------------------- guards


def test_accept_twice_raises(db: Database, merge_setup: dict[str, str]) -> None:
    service = SecurityLinksService(db)
    service.accept_merge(merge_setup["decision_id"], into=merge_setup["survivor"])

    with pytest.raises(UserError, match="not pending"):
        service.accept_merge(merge_setup["decision_id"], into=merge_setup["survivor"])


def test_accept_wrong_into_raises(db: Database, merge_setup: dict[str, str]) -> None:
    """``into`` != the decision's candidate_security_id -> UserError.

    The confirming safety check: passing a security id that is not the
    decision's own candidate must raise MUTATION_INVALID_INPUT before any
    other validation, mirroring
    ``MerchantLinksService.set``'s ``target_merchant_id`` guard. Matters most
    on a tied group, where accepting the wrong decision_id both merges into
    the wrong security AND auto-rejects the right one.
    """
    other = _mint(db, name="Some Other Fund", created_by="user")

    with pytest.raises(UserError, match="does not match"):
        SecurityLinksService(db).accept_merge(merge_setup["decision_id"], into=other)

    # Rolled back: still pending, provisional binding untouched.
    assert SecurityLinkDecisionsRepo(db).count_pending() == 1
    assert _accepted_binding(db) == merge_setup["provisional"]
    assert _security_exists(db, merge_setup["provisional"])


def test_accept_unknown_decision_raises(db: Database) -> None:
    with pytest.raises(UserError, match="No security-link decision"):
        SecurityLinksService(db).accept_merge("deadbeef0000", into="sec000000000")


def test_accept_raises_when_ref_is_unbound(
    db: Database, merge_setup: dict[str, str]
) -> None:
    link_id = db.execute(
        "SELECT link_id FROM app.security_links WHERE status = 'accepted'"
    ).fetchone()
    assert link_id is not None
    SecurityLinksRepo(db).reverse(
        link_id=str(link_id[0]), reversed_by="user", actor="cli"
    )

    with pytest.raises(UserError, match="No accepted binding"):
        SecurityLinksService(db).accept_merge(
            merge_setup["decision_id"], into=merge_setup["survivor"]
        )

    assert SecurityLinkDecisionsRepo(db).count_pending() == 1


def test_accept_raises_when_provisional_is_user_authored(db: Database) -> None:
    """Pre-write guard: refuses before the first write, not just at the last.

    ``SecuritiesRepo.delete`` also enforces "never delete a user-authored
    row", but only at step 7 of the cascade (after four writes already ran).
    This check moves the refusal ahead of the first write.
    """
    create_core_tables(db)
    survivor = _mint(db, name="Vanguard Total Stock Market ETF", created_by="user")
    user_bound = _mint(db, name="My Custom Security", created_by="user")
    SecurityLinksRepo(db).insert(
        security_id=user_bound,
        ref_kind=_REF_KIND,
        ref_value=_REF_VALUE,
        source_type="plaid",
        decided_by="user",
        actor="cli",
    )
    decision = SecurityLinkDecisionsRepo(db).insert(
        ref_kind=_REF_KIND,
        ref_value=_REF_VALUE,
        source_type="plaid",
        candidate_security_id=survivor,
        actor="system",
    )
    assert decision.target_id is not None

    with pytest.raises(UserError, match="user-authored"):
        SecurityLinksService(db).accept_merge(decision.target_id, into=survivor)

    assert _accepted_binding(db, ref_value=_REF_VALUE) == user_bound
    assert _security_exists(db, user_bound)
    assert SecurityLinkDecisionsRepo(db).count_pending() == 1


def test_accept_raises_when_candidate_is_missing(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """A dangling candidate must not become the ref's new binding."""
    db.execute(
        "DELETE FROM app.securities WHERE security_id = ?", [merge_setup["survivor"]]
    )

    with pytest.raises(UserError, match="No security found"):
        SecurityLinksService(db).accept_merge(
            merge_setup["decision_id"], into=merge_setup["survivor"]
        )

    assert _accepted_binding(db) == merge_setup["provisional"]
    assert SecurityLinkDecisionsRepo(db).count_pending() == 1


def test_accept_raises_when_ref_is_already_bound_to_the_candidate(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """Nothing to merge — and repointing a link onto itself is not a no-op."""
    link_id = db.execute(
        "SELECT link_id FROM app.security_links WHERE status = 'accepted'"
    ).fetchone()
    assert link_id is not None
    SecurityLinksRepo(db).repoint(
        link_id=str(link_id[0]),
        new_security_id=merge_setup["survivor"],
        decided_by="user",
        actor="cli",
    )

    with pytest.raises(UserError, match="already bound"):
        SecurityLinksService(db).accept_merge(
            merge_setup["decision_id"], into=merge_setup["survivor"]
        )

    assert SecurityLinkDecisionsRepo(db).count_pending() == 1


# ---------------------------------------------------------------- gauge


def test_accept_refreshes_the_review_pending_gauge(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """Regression guard: a stale gauge is worse than no gauge (Task 10 review finding).

    Before accept, the gauge reflects the one pending decision seeded by
    ``merge_setup``; after accept it must drop to 0 — not stay pinned at
    whatever value the last refresh (or no refresh at all) left behind.
    """
    SECURITY_LINK_REVIEW_PENDING.set(0)  # isolate from other tests' last value

    SecurityLinksService(db).accept_merge(
        merge_setup["decision_id"], into=merge_setup["survivor"]
    )

    assert SecurityLinkDecisionsRepo(db).count_pending() == 0
    assert SECURITY_LINK_REVIEW_PENDING._value.get() == 0  # type: ignore[reportPrivateUsage] — testing prometheus internals


def test_reject_refreshes_the_review_pending_gauge(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """Reject must also refresh the gauge — a sibling stays pending, so the count is 1, not 0."""
    other = _mint(db, name="Vanguard Total Market Index", created_by="user")
    sibling = SecurityLinkDecisionsRepo(db).insert(
        ref_kind=_REF_KIND,
        ref_value=_REF_VALUE,
        source_type="plaid",
        candidate_security_id=other,
        actor="system",
    )
    assert sibling.target_id is not None
    SECURITY_LINK_REVIEW_PENDING.set(0)  # isolate from other tests' last value

    SecurityLinksService(db).reject_merge(merge_setup["decision_id"])

    assert SecurityLinkDecisionsRepo(db).count_pending() == 1
    assert SECURITY_LINK_REVIEW_PENDING._value.get() == 1  # type: ignore[reportPrivateUsage] — testing prometheus internals


def test_a_failing_gauge_does_not_fail_a_saved_rejection(
    db: Database, merge_setup: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The rejection commits first, so reporting an error would invite a bad retry."""

    def _fail(_value: float) -> None:
        raise RuntimeError("gauge unavailable")

    monkeypatch.setattr(SECURITY_LINK_REVIEW_PENDING, "set", _fail)

    SecurityLinksService(db).reject_merge(merge_setup["decision_id"])

    decision = SecurityLinkDecisionsRepo(db).fetch_by_id(merge_setup["decision_id"])
    assert decision is not None and decision["status"] == "rejected"


# ---------------------------------------------------------------- reject


def test_reject_keeps_minted_security(
    db: Database, merge_setup: dict[str, str]
) -> None:
    SecurityLinksService(db).reject_merge(merge_setup["decision_id"])

    assert _security_exists(db, merge_setup["provisional"])
    assert _accepted_binding(db) == merge_setup["provisional"]
    assert SecurityLinkDecisionsRepo(db).count_pending() == 0
    decision = SecurityLinkDecisionsRepo(db).fetch_by_id(merge_setup["decision_id"])
    assert decision is not None and decision["status"] == "rejected"


def test_reject_leaves_sibling_candidates_pending(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """Rejecting one candidate does not answer the others for the same ref."""
    other = _mint(db, name="Vanguard Total Market Index", created_by="user")
    sibling = SecurityLinkDecisionsRepo(db).insert(
        ref_kind=_REF_KIND,
        ref_value=_REF_VALUE,
        source_type="plaid",
        candidate_security_id=other,
        actor="system",
    )
    assert sibling.target_id is not None

    SecurityLinksService(db).reject_merge(merge_setup["decision_id"])

    row = SecurityLinkDecisionsRepo(db).fetch_by_id(sibling.target_id)
    assert row is not None and row["status"] == "pending"
    assert SecurityLinkDecisionsRepo(db).count_pending() == 1


def test_reject_twice_raises(db: Database, merge_setup: dict[str, str]) -> None:
    service = SecurityLinksService(db)
    service.reject_merge(merge_setup["decision_id"])

    with pytest.raises(UserError, match="not pending"):
        service.reject_merge(merge_setup["decision_id"])


def test_reject_unknown_decision_raises(db: Database) -> None:
    with pytest.raises(UserError, match="No security-link decision"):
        SecurityLinksService(db).reject_merge("deadbeef0000")


# ---------------------------------------------------- failure injection


def _fail(*_args: Any, **_kwargs: Any) -> None:
    raise RuntimeError("injected failure")


@pytest.mark.parametrize(
    ("repo_cls", "method"),
    [
        (SecuritiesRepo, "delete"),
        (SecurityLinksRepo, "repoint"),
        (LotSelectionsRepo, "set_for_disposal"),
    ],
)
def test_accept_rolls_back_entirely_on_any_write_failure(
    db: Database,
    merge_setup: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    repo_cls: type,
    method: str,
) -> None:
    """A merge either fully applies or leaves nothing behind — never a half-merge."""
    provisional = merge_setup["provisional"]
    old_lot = add_lot(db, security_id=provisional)
    add_disposal(db, "itx_sell", provisional)
    LotSelectionsRepo(db).set_for_disposal(
        investment_transaction_id="itx_sell",
        selections=[(old_lot, Decimal("5"))],
        actor="cli",
    )
    sibling = SecurityLinkDecisionsRepo(db).insert(
        ref_kind=_REF_KIND,
        ref_value=_REF_VALUE,
        source_type="plaid",
        candidate_security_id=_mint(db, name="Another Fund", created_by="user"),
        actor="system",
    )
    assert sibling.target_id is not None
    monkeypatch.setattr(repo_cls, method, _fail)

    with pytest.raises(RuntimeError, match="injected failure"):
        SecurityLinksService(db).accept_merge(
            merge_setup["decision_id"], into=merge_setup["survivor"]
        )

    repo = SecurityLinkDecisionsRepo(db)
    assert _accepted_binding(db) == provisional
    assert _security_exists(db, provisional)
    # 2 raw pending decision rows (the original + sibling) share one
    # (ref_kind, ref_value), so count_pending() — the review-unit count —
    # is 1, not 2. list_pending() below proves both rows individually
    # survived the rollback.
    assert repo.count_pending() == 1
    assert len(repo.list_pending()) == 2
    decision = repo.fetch_by_id(merge_setup["decision_id"])
    assert decision is not None and decision["status"] == "pending"
    assert LotSelectionsRepo(db).list_for_disposal("itx_sell") == [
        (old_lot, Decimal("5"))
    ]
    reversed_links = db.execute(
        "SELECT COUNT(*) FROM app.security_links WHERE status = 'reversed'"
    ).fetchone()
    assert reversed_links is not None and reversed_links[0] == 0


# ---------------------------------------------------------------- reads


def test_read_methods_delegate_to_the_decisions_repo(
    db: Database, merge_setup: dict[str, str]
) -> None:
    service = SecurityLinksService(db)

    assert service.count_pending() == 1
    pending = service.list_pending()
    assert [row["decision_id"] for row in pending] == [merge_setup["decision_id"]]
    assert len(service.history(limit=10)) == 1


def test_pending_enriches_candidate_with_ticker_and_name(db: Database) -> None:
    """The reviewer must see the candidate's identity, not a bare id (Task 12 finding).

    ``list_pending()`` rows carry only ``candidate_security_id`` — ``pending()``
    must join against ``app.securities`` so the CLI can show what the merge
    candidate actually IS.
    """
    survivor = (
        SecuritiesRepo(db)
        .upsert(
            security_id=None,
            name="Vanguard Total Stock Market ETF",
            security_type="etf",
            ticker="VTI",
            created_by="user",
            actor="cli",
        )
        .target_id
    )
    assert survivor is not None
    provisional = _mint(db, name="Vanguard Total Stock Mkt ETF", created_by="plaid")
    SecurityLinksRepo(db).insert(
        security_id=provisional,
        ref_kind=_REF_KIND,
        ref_value=_REF_VALUE,
        source_type="plaid",
        decided_by="auto",
        actor="system",
    )
    SecurityLinkDecisionsRepo(db).insert(
        ref_kind=_REF_KIND,
        ref_value=_REF_VALUE,
        source_type="plaid",
        provider_ticker="VTI",
        provider_name="Vanguard Total Stock Mkt ETF",
        candidate_security_id=survivor,
        confidence_score=0.5,
        match_reason="fuzzy_name",
        actor="system",
    )

    groups = SecurityLinksService(db).pending()

    assert len(groups) == 1
    group = groups[0]
    assert group.ref_kind == _REF_KIND
    assert group.ref_value == _REF_VALUE
    assert group.provider_ticker == "VTI"
    assert len(group.candidates) == 1
    candidate = group.candidates[0]
    assert candidate.candidate_security_id == survivor
    assert candidate.candidate_ticker == "VTI"
    assert candidate.candidate_name == "Vanguard Total Stock Market ETF"
    assert candidate.match_reason == "fuzzy_name"


def test_pending_groups_tied_candidates_for_the_same_ref(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """Sibling decisions for one ref (an identifier tie) form ONE group, not two."""
    other = _mint(db, name="Vanguard Total Market Index", created_by="user")
    sibling = SecurityLinkDecisionsRepo(db).insert(
        ref_kind=_REF_KIND,
        ref_value=_REF_VALUE,
        source_type="plaid",
        candidate_security_id=other,
        actor="system",
    )
    assert sibling.target_id is not None

    groups = SecurityLinksService(db).pending()

    assert len(groups) == 1
    decision_ids = {c.decision_id for c in groups[0].candidates}
    assert decision_ids == {merge_setup["decision_id"], sibling.target_id}
    # count_pending() must agree with len(groups) — both count the review
    # unit (ref_kind, ref_value), not the 2 raw decision rows, or the MCP
    # envelope's total_count/returned_count disagree on units (MB-175 review).
    assert SecurityLinkDecisionsRepo(db).count_pending() == 1


def test_pending_candidate_with_deleted_security_has_no_ticker_or_name(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """A candidate whose catalog row is gone degrades to (None, None), never raises."""
    db.execute(
        "DELETE FROM app.securities WHERE security_id = ?", [merge_setup["survivor"]]
    )

    groups = SecurityLinksService(db).pending()

    candidate = groups[0].candidates[0]
    assert candidate.candidate_security_id == merge_setup["survivor"]
    assert candidate.candidate_ticker is None
    assert candidate.candidate_name is None


def test_pending_empty_when_no_decisions(db: Database) -> None:
    assert SecurityLinksService(db).pending() == []


# ------------------------------------------------------- price-mark repoint


def _mark(
    db: Database, security_id: str, *, day: str = "2026-06-30", close: str = "42.50"
) -> None:
    SecurityPriceRepo(db).set(
        security_id,
        date.fromisoformat(day),
        "USD",
        close=Decimal(close),
        note=None,
        actor="cli",
    )


def _mark_owner(db: Database, *, day: str = "2026-06-30") -> str | None:
    row = db.execute(
        "SELECT security_id FROM app.security_price_overrides WHERE price_date = ?",
        [date.fromisoformat(day)],
    ).fetchone()
    return None if row is None else str(row[0])


def test_accept_repoints_price_marks_onto_survivor(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """A user's explicit price is a fourth link-free reference to the catalog.

    ``app.security_price_overrides.security_id`` sits alongside lot selections,
    links, and manual events, and the merge moved only the first three. Deleting
    the provisional catalog row leaves the mark keyed to a dead security:
    ``fct_security_prices`` keeps emitting it, ``dim_holdings`` joins it to
    nothing, and the surviving position silently drops back to provider pricing.
    """
    _mark(db, merge_setup["provisional"])

    SecurityLinksService(db).accept_merge(
        merge_setup["decision_id"], into=merge_setup["survivor"]
    )

    assert _mark_owner(db) == merge_setup["survivor"]


def test_price_mark_repoint_undoes_with_the_rest_of_the_merge(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """The mark repoint rides the merge's operation_id — a partial undo is a defect."""
    _mark(db, merge_setup["provisional"])

    with operation() as op:
        SecurityLinksService(db).accept_merge(
            merge_setup["decision_id"], into=merge_setup["survivor"]
        )
    assert _mark_owner(db) == merge_setup["survivor"]

    UndoService(db).undo(op, actor="cli")

    assert _mark_owner(db) == merge_setup["provisional"]


def _mark_created_at(db: Database, security_id: str, *, day: str = "2026-06-30") -> Any:
    row = db.execute(
        "SELECT created_at FROM app.security_price_overrides "
        "WHERE security_id = ? AND price_date = ?",
        [security_id, date.fromisoformat(day)],
    ).fetchone()
    return None if row is None else row[0]


def test_a_repointed_price_mark_keeps_its_original_authoring_time(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """Moving a mark between securities is not re-authoring it.

    ``SecurityPriceRepo.set`` documents that ``created_at`` survives an update so
    a correction cannot erase when the mark was first written. The merge moves a
    mark by delete-then-set, which makes the ``ON CONFLICT`` branch unreachable —
    so the insert default stamped the merge time and the guarantee held for every
    path except this one. The audit trail then disagrees with the row: the delete
    event captures a ``before`` created months ago and the row that replaces it
    claims to have been authored during the merge.
    """
    _mark(db, merge_setup["provisional"])
    authored = datetime(2026, 1, 15, 9, 30, 0, tzinfo=UTC)
    db.execute(
        "UPDATE app.security_price_overrides SET created_at = ? WHERE security_id = ?",
        [authored, merge_setup["provisional"]],
    )

    SecurityLinksService(db).accept_merge(
        merge_setup["decision_id"], into=merge_setup["survivor"]
    )

    assert _mark_owner(db) == merge_setup["survivor"]
    assert _mark_created_at(db, merge_setup["survivor"]) == authored


def test_a_colliding_price_mark_blocks_the_merge(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """Two marks for one date cannot both survive a composite primary key.

    Picking a winner would silently discard a number the user typed. The merge
    already refuses when a lot selection cannot be deterministically remapped;
    this is the same condition on the same transaction, so it takes the same
    answer — refuse, and leave both marks for the user to resolve.
    """
    _mark(db, merge_setup["provisional"], close="42.50")
    _mark(db, merge_setup["survivor"], close="43.10")

    with pytest.raises(UserError) as caught:
        SecurityLinksService(db).accept_merge(
            merge_setup["decision_id"], into=merge_setup["survivor"]
        )

    assert caught.value.code == error_codes.MUTATION_CONSTRAINT_VIOLATION
    assert _security_exists(db, merge_setup["provisional"])


# --------------------------------------------------------- feed-key decisions


def _feed_key_decision(db: Database, *, security_id: str) -> str:
    """A pending tiingo_ticker decision — the shape PriceService queues."""
    event = SecurityLinkDecisionsRepo(db).insert(
        ref_kind="tiingo_ticker",
        ref_value="BHP",
        source_type="tiingo",
        candidate_security_id=security_id,
        provider_ticker="BHP",
        provider_name="Bharat Heavy Electricals",
        match_reason="name_divergence",
        actor="system",
    )
    assert event.target_id is not None
    return event.target_id


def test_a_feed_key_decision_can_be_accepted(db: Database) -> None:
    """A queue that cannot be drained is worse than no queue.

    `accept_merge` requires an accepted binding for the ref to move onto the
    survivor. A feed-key decision never has one — that absence is precisely WHY
    PriceService queued it — so routing one through the merge path raises "has
    nothing to merge away" and the security stays unpriced forever, with the
    review row stuck pending. Accepting a feed key CREATES the binding.
    """
    security = _mint(db, name="BHP Group Ltd", created_by="user")
    decision_id = _feed_key_decision(db, security_id=security)

    SecurityLinksService(db).accept(decision_id, into=security)

    assert (
        _accepted_binding(db, "BHP", ref_kind="tiingo_ticker", source_type="tiingo")
        == security
    )
    decision = SecurityLinkDecisionsRepo(db).fetch_by_id(decision_id)
    assert decision is not None and decision["status"] == "accepted"


def test_accepting_a_feed_key_keeps_the_security(db: Database) -> None:
    """Binding a price feed is not a merge — nothing is deleted or re-pointed.

    The merge path ends by DELETEing the provisional catalog row. Reaching it
    with a feed-key decision would destroy the very security the user is trying
    to price.
    """
    security = _mint(db, name="BHP Group Ltd", created_by="user")
    decision_id = _feed_key_decision(db, security_id=security)

    SecurityLinksService(db).accept(decision_id, into=security)

    assert _security_exists(db, security)


def test_a_feed_key_grant_is_verified_inside_the_write_transaction(
    db: Database,
) -> None:
    """The bind path must check its grant where the merge path does — in the txn.

    ``services.md`` requires a confirmation grant be verified "against live state
    inside the same write transaction, immediately before the first mutation" and
    forbids verifying and then opening a separate one. ``accept_merge`` obeys via
    ``verify_accept``; the feed-key branch verified in the MCP layer and *then*
    called this method, which opens its own transaction. Anything that queued a
    sibling candidate for this ref in the gap would be auto-rejected by a bind the
    user approved when that row was not part of its blast radius.

    Asserting the callback sees pre-mutation state is what distinguishes "inside
    the transaction, before the first write" from merely "called at some point" —
    a callback invoked after ``update_status`` would observe 'accepted' here.
    """
    security = _mint(db, name="BHP Group Ltd", created_by="user")
    decision_id = _feed_key_decision(db, security_id=security)
    verified = False

    def refuse() -> None:
        nonlocal verified
        verified = True
        live = SecurityLinkDecisionsRepo(db).fetch_by_id(decision_id)
        assert live is not None and live["status"] == "pending"
        assert (
            _accepted_binding(db, "BHP", ref_kind="tiingo_ticker", source_type="tiingo")
            is None
        )
        raise UserError("Confirmation mismatch", code="mutation_confirmation_mismatch")

    with pytest.raises(UserError, match="Confirmation mismatch"):
        SecurityLinksService(db).accept_feed_key(
            decision_id, into=security, verify_accept=refuse
        )

    assert verified
    live = SecurityLinkDecisionsRepo(db).fetch_by_id(decision_id)
    assert live is not None and live["status"] == "pending"
    assert (
        _accepted_binding(db, "BHP", ref_kind="tiingo_ticker", source_type="tiingo")
        is None
    )


def test_accept_reports_binding_a_feed_key_as_a_bind(db: Database) -> None:
    """The caller cannot see which mechanism ran, and the two are opposite.

    ``accept`` routes on ref_kind, so a surface that reports one fixed outcome
    tells the user it merged two securities when it only created a link. The
    routing decision is the service's; the word for it has to come back with it
    rather than be re-derived from ``FEED_KEY_REF_KINDS`` in every adapter.
    """
    security = _mint(db, name="BHP Group Ltd", created_by="user")
    decision_id = _feed_key_decision(db, security_id=security)

    outcome = SecurityLinksService(db).accept(decision_id, into=security)

    assert outcome == "bound"


def test_accept_reports_merging_an_identity_decision_as_a_merge(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """The other half of the same contract."""
    outcome = SecurityLinksService(db).accept(
        merge_setup["decision_id"], into=merge_setup["survivor"]
    )

    assert outcome == "merged"


def test_accept_merge_refuses_a_feed_key_decision_called_directly(
    db: Database,
) -> None:
    """The lower-level method must defend itself, not rely on the router.

    ``accept``'s ref_kind dispatch is what keeps a feed key out of the merge
    path today, so every existing test proves the *router* is right. A caller
    that reaches ``accept_merge`` another way — a future surface, a batch
    helper — would destroy the security the user was trying to price. The
    refusal is structural (a feed key has no accepted binding to move, which is
    why it was queued), and this pins it as a guarantee rather than a
    side effect.
    """
    security = _mint(db, name="BHP Group Ltd", created_by="user")
    decision_id = _feed_key_decision(db, security_id=security)

    with pytest.raises(UserError) as caught:
        SecurityLinksService(db).accept_merge(decision_id, into=security)

    assert caught.value.code == error_codes.MUTATION_CONSTRAINT_VIOLATION
    assert _security_exists(db, security), "the security must survive the refusal"


def test_an_identity_decision_still_takes_the_merge_path(
    db: Database, merge_setup: dict[str, str]
) -> None:
    """The dispatcher must not turn a merge into a bare binding.

    The adversarial partner to the two tests above: same entry point, and the
    provisional catalog row must still be merged away.
    """
    SecurityLinksService(db).accept(
        merge_setup["decision_id"], into=merge_setup["survivor"]
    )

    assert not _security_exists(db, merge_setup["provisional"])
    assert _accepted_binding(db) == merge_setup["survivor"]
