"""``UndoService`` — undo / history / get over audited operations (REC-PR3 Phase 6).

Exercises the four undo outcomes the contract names (round-trip, already-undone,
cascade-blocked, not-found) plus the two read surfaces, against a real DB and
real repos (no mocks). Operations are built by wrapping repo calls in
``operation()`` so they share an ``operation_id``, exactly as the MCP/CLI seam does.
"""

from __future__ import annotations

import json
from collections.abc import Collection
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock

import pytest

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.metrics.registry import ACCOUNT_LINK_REVIEW_PENDING
from moneybin.privacy.consent import ConsentMode
from moneybin.repositories.account_link_decisions_repo import AccountLinkDecisionsRepo
from moneybin.repositories.account_links_repo import AccountLinksRepo
from moneybin.repositories.account_settings_repo import AccountSettingsRepo
from moneybin.repositories.base import BaseRepo
from moneybin.repositories.consent_repo import ConsentRepo
from moneybin.repositories.exchange_rate_repo import ExchangeRateOverridesRepo
from moneybin.repositories.match_decisions_repo import MatchDecisionsRepo
from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo
from moneybin.repositories.transaction_notes_repo import TransactionNotesRepo
from moneybin.repositories.transaction_tags_repo import TransactionTagsRepo
from moneybin.services.account_links_service import AccountLinksService
from moneybin.services.account_resolver import refresh_account_link_pending_gauge
from moneybin.services.audit_service import AuditService
from moneybin.services.mutation_context import operation
from moneybin.services.undo_service import UndoService
from moneybin.tables import (
    ACCOUNT_SETTINGS,
    EXCHANGE_RATE_OVERRIDES,
    MATCH_DECISIONS,
    PROFILE_SETTINGS,
    TableRef,
)
from tests.moneybin.db_helpers import create_core_tables, link_dim_accounts

_Restatement = tuple[Database, set[str], str]


def _record_restatements(monkeypatch: pytest.MonkeyPatch) -> list[_Restatement]:
    """Replace ``restate_after_write`` with a recorder of what each undo restated.

    Inputs are recorded by qualified name: the undo builds its refs from the
    audit rows, so they carry no ``audience``, and the restate keys on the name.
    """
    restated: list[_Restatement] = []

    def record(
        target_db: Database, inputs: Collection[TableRef], *, committed_change: str
    ) -> None:
        restated.append((target_db, {t.full_name for t in inputs}, committed_change))

    monkeypatch.setattr("moneybin.services.restate.restate_after_write", record)
    return restated


def _pending_gauge() -> int:
    """Read the live account-link pending gauge value."""
    return int(ACCOUNT_LINK_REVIEW_PENDING._value.get())  # type: ignore[reportPrivateUsage] — testing prometheus internals


def _insert_dim_account(db: Database, account_id: str, account_name: str) -> None:
    db.execute(
        "INSERT INTO core.dim_accounts (account_id, account_name, source_type) "
        "VALUES (?, ?, ?)",
        [account_id, account_name, "csv"],
    )


def _insert_pending_decision(
    db: Database, decision_id: str, provisional: str, candidate: str
) -> None:
    AccountLinkDecisionsRepo(db).insert(
        decision_id=decision_id,
        provisional_account_id=provisional,
        candidate_account_id=candidate,
        confidence_score=0.9,
        match_signals={"signal": "institution_last4", "value": "***"},
        decided_by="auto",
        actor="system",
        status="pending",
    )


def _insert_source_native_link(db: Database, account_id: str) -> None:
    """The mapping ``set`` re-points onto the candidate; a merge refuses without one."""
    AccountLinksRepo(db).insert(
        link_id=f"link_{account_id}",
        account_id=account_id,
        ref_kind="source_native",
        ref_value=f"ref_{account_id}",
        source_type="csv",
        source_origin="bank_a",
        decided_by="auto",
        actor="system",
        status="accepted",
    )


def _decision_status(db: Database, decision_id: str) -> str | None:
    row = db.execute(
        "SELECT status FROM app.account_link_decisions WHERE decision_id = ?",
        [decision_id],
    ).fetchone()
    return row[0] if row else None


def _note_and_tag_op(db: Database) -> str:
    """One operation that adds a note and a tag to txn_1; returns its op id."""
    with operation() as op:
        TransactionNotesRepo(db).add(
            transaction_id="txn_1", note_id="n1", text="hi", actor="cli"
        )
        TransactionTagsRepo(db).add(transaction_id="txn_1", tag="trip", actor="cli")
    return op


def _tag_op(db: Database, tag: str) -> str:
    with operation() as op:
        TransactionTagsRepo(db).add(transaction_id="txn_1", tag=tag, actor="cli")
    return op


def _note_op(db: Database, note_id: str = "n1", text: str = "hi") -> str:
    """Add note ``note_id`` to txn_1; returns its op id."""
    with operation() as op:
        TransactionNotesRepo(db).add(
            transaction_id="txn_1", note_id=note_id, text=text, actor="cli"
        )
    return op


def _edit_note_op(db: Database, note_id: str = "n1", text: str = "edited") -> str:
    """Edit note ``note_id`` — a second op on the same row, so it blocks the add.

    A real cascade blocker now that ``target_id`` is the entity PK (row-grain).
    """
    with operation() as op:
        TransactionNotesRepo(db).edit(note_id=note_id, text=text, actor="cli")
    return op


class TestUndo:
    """undo(operation_id) reverses every row in the operation as a unit."""

    def test_expected_audit_ids_refuse_an_appended_operation_event_before_writes(
        self, db: Database
    ) -> None:
        """A preview cannot authorize an operation whose event set later grows."""
        op = _note_op(db)
        previewed_ids = tuple(
            event.audit_id for event in UndoService(db).get(op).events
        )
        before_audit_rows = db.execute("SELECT COUNT(*) FROM app.audit_log").fetchone()
        assert before_audit_rows is not None

        with operation(op):
            AuditService(db).record_audit_event(
                action="note.preview_marker",
                target=("app", "transaction_notes", None),
                before=None,
                after={"reason": "appended after preview"},
                actor="test",
            )

        with pytest.raises(UserError) as exc:
            UndoService(db).undo(op, actor="cli", expected_audit_ids=previewed_ids)

        assert exc.value.code == error_codes.MUTATION_CONFIRMATION_MISMATCH
        assert db.execute(
            "SELECT text FROM app.transaction_notes WHERE note_id = 'n1'"
        ).fetchone() == ("hi",)
        assert db.execute("SELECT COUNT(*) FROM app.audit_log").fetchone() == (
            before_audit_rows[0] + 1,
        )

    def test_round_trip_removes_all_rows(self, db: Database) -> None:
        op = _note_and_tag_op(db)
        result = UndoService(db).undo(op, actor="cli")
        assert result.undone_operation_id == op
        assert result.reversed_row_count == 2
        assert set(result.tables) == {"transaction_notes", "transaction_tags"}
        notes = db.execute("SELECT COUNT(*) FROM app.transaction_notes").fetchone()
        tags = db.execute("SELECT COUNT(*) FROM app.transaction_tags").fetchone()
        assert notes == (0,) and tags == (0,)

    def test_undo_is_itself_undoable(self, db: Database) -> None:
        op = _note_and_tag_op(db)
        undo_result = UndoService(db).undo(op, actor="cli")
        # Undoing the undo restores the original rows.
        UndoService(db).undo(undo_result.undo_operation_id, actor="cli")
        notes = db.execute("SELECT COUNT(*) FROM app.transaction_notes").fetchone()
        tags = db.execute("SELECT COUNT(*) FROM app.transaction_tags").fetchone()
        assert notes == (1,) and tags == (1,)

    def test_an_undo_restates_every_restating_table_it_touched_once(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        create_core_tables(db)
        _insert_dim_account(db, "acct-fx", "FX Account")
        restated = _record_restatements(monkeypatch)
        with operation() as op:
            AccountSettingsRepo(db).set(
                account_id="acct-fx",
                official_name=None,
                last_four=None,
                account_subtype=None,
                holder_category=None,
                currency_code="EUR",
                credit_limit=None,
                archived=False,
                archived_at=None,
                include_in_net_worth=True,
                default_cost_basis_method="average",
                investment_source_type=None,
                investment_source_type_changed_at=None,
                archived_changed_at=None,
                currency_code_changed_at=None,
                default_cost_basis_method_changed_at=None,
                actor="test",
            )
            ExchangeRateOverridesRepo(db).set(
                "EUR",
                "USD",
                date(2026, 3, 1),
                rate=Decimal("1.50000000"),
                note=None,
                actor="test",
            )

        UndoService(db).undo(op, actor="test")

        assert restated == [
            (
                db,
                {ACCOUNT_SETTINGS.full_name, EXCHANGE_RATE_OVERRIDES.full_name},
                "undo",
            ),
        ]

    def test_undo_of_a_display_only_account_setting_restates_nothing(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Only restating columns count; a rename's images differ in none."""
        _settings_set(db, official_name="Brokerage")
        restated = _record_restatements(monkeypatch)
        with operation() as op:
            _settings_set(db, official_name="Renamed", last_four="1234")

        UndoService(db).undo(op, actor="test")

        assert restated == []

    def test_undo_of_an_archive_restates_account_settings(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _settings_set(db, official_name="Brokerage")
        restated = _record_restatements(monkeypatch)
        with operation() as op:
            _settings_set(
                db,
                official_name="Brokerage",
                archived=True,
                archived_at=date(2026, 1, 2),
            )

        UndoService(db).undo(op, actor="test")

        assert restated == [(db, {ACCOUNT_SETTINGS.full_name}, "undo")]

    @pytest.mark.parametrize("setting", ["display_currency_targets", "home_currency"])
    def test_profile_setting_undo_restates_profile_settings(
        self, db: Database, monkeypatch: pytest.MonkeyPatch, setting: str
    ) -> None:
        """Display targets restate too: the currency lots fold the row's history."""
        repo = ProfileSettingsRepo(db)
        repo.set_home_currency("USD", actor="test")
        restated = _record_restatements(monkeypatch)
        with operation() as op:
            if setting == "home_currency":
                repo.set_home_currency("EUR", actor="test")
            else:
                repo.set_display_currency_targets(["EUR"], actor="test")

        UndoService(db).undo(op, actor="test")

        assert restated == [(db, {PROFILE_SETTINGS.full_name}, "undo")]

    def test_transfer_decision_undo_restates_match_decisions(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        event = MatchDecisionsRepo(db).insert(
            match_id="transfer-to-undo",
            source_transaction_id_a="out",
            source_type_a="manual",
            source_origin_a="user",
            source_transaction_id_b="in",
            source_type_b="manual",
            source_origin_b="user",
            account_id="acct-a",
            account_id_b="acct-b",
            confidence_score=1.0,
            match_signals={},
            match_tier=None,
            match_type="transfer",
            match_status="accepted",
            decided_by="user",
            actor="test",
        )
        restated = _record_restatements(monkeypatch)

        UndoService(db).undo(event.operation_id, actor="test")

        assert restated == [(db, {MATCH_DECISIONS.full_name}, "undo")]

    def test_transfer_endpoint_undo_restates_match_decisions(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        MatchDecisionsRepo(db).insert(
            match_id="transfer-to-repoint",
            source_transaction_id_a="out",
            source_type_a="manual",
            source_origin_a="user",
            source_transaction_id_b="in",
            source_type_b="manual",
            source_origin_b="user",
            account_id="acct-a",
            account_id_b="acct-b",
            confidence_score=1.0,
            match_signals={},
            match_tier=None,
            match_type="transfer",
            match_status="accepted",
            decided_by="user",
            actor="test",
        )
        with operation() as repoint_operation_id:
            MatchDecisionsRepo(db).repoint_account(
                from_account_id="acct-a",
                to_account_id="acct-c",
                actor="test",
            )
        restated = _record_restatements(monkeypatch)

        UndoService(db).undo(repoint_operation_id, actor="test")

        assert restated == [(db, {MATCH_DECISIONS.full_name}, "undo")]

    def test_not_found_raises(self, db: Database) -> None:
        with pytest.raises(UserError) as exc:
            UndoService(db).undo("op_does_not_exist", actor="cli")
        assert exc.value.code == error_codes.UNDO_OPERATION_NOT_FOUND

    def test_already_undone_raises(self, db: Database) -> None:
        op = _note_and_tag_op(db)
        UndoService(db).undo(op, actor="cli")
        with pytest.raises(UserError) as exc:
            UndoService(db).undo(op, actor="cli")
        assert exc.value.code == error_codes.UNDO_ALREADY_UNDONE

    def test_independent_children_same_txn_do_not_block(self, db: Database) -> None:
        # Two notes on the same transaction are different rows — undoing the first
        # must not be blocked by the second (row-grain cascade: target_id is the
        # entity PK, not the parent transaction_id).
        notes = TransactionNotesRepo(db)
        with operation() as op1:
            notes.add(transaction_id="txn_1", note_id="n1", text="a", actor="cli")
        with operation():
            notes.add(transaction_id="txn_1", note_id="n2", text="b", actor="cli")
        UndoService(db).undo(op1, actor="cli")  # n2 is a different row — no block
        remaining = db.execute(
            "SELECT note_id FROM app.transaction_notes ORDER BY note_id"
        ).fetchall()
        assert remaining == [("n2",)]

    def test_cascade_blocked_lists_blocker(self, db: Database) -> None:
        op1 = _note_op(db)  # add note n1
        op2 = _edit_note_op(db)  # edit the SAME row n1, later → blocks op1
        with pytest.raises(UserError) as exc:
            UndoService(db).undo(op1, actor="cli")
        assert exc.value.code == error_codes.UNDO_CASCADE_BLOCKED
        assert exc.value.recovery_actions is not None
        blockers = [a.arguments["operation_id"] for a in exc.value.recovery_actions]
        assert blockers == [op2]

    def test_cascade_resolves_after_blocker_undone(self, db: Database) -> None:
        op1 = _note_op(db)  # add note n1
        op2 = _edit_note_op(db)  # edit n1 (blocks op1)
        UndoService(db).undo(op2, actor="cli")  # clear the blocker first
        UndoService(db).undo(op1, actor="cli")  # now op1 undoes cleanly
        notes = db.execute("SELECT COUNT(*) FROM app.transaction_notes").fetchone()
        assert notes == (0,)

    def test_can_reundo_after_round_trip(self, db: Database) -> None:
        # op -> undo -> undo-the-undo restores op's effect, so op is LIVE again and
        # must be undoable a second time. "Already undone" is net liveness, not
        # "an undo of op was ever recorded".
        op = _tag_op(db, "a")
        undo1 = UndoService(db).undo(op, actor="cli")  # tag removed
        UndoService(db).undo(undo1.undo_operation_id, actor="cli")  # tag back, op live
        UndoService(db).undo(op, actor="cli")  # must succeed, not raise already_undone
        tags = db.execute("SELECT COUNT(*) FROM app.transaction_tags").fetchone()
        assert tags == (0,)

    def test_cascade_blocks_after_blocker_round_trip(self, db: Database) -> None:
        # op2 modified op1's row after it, then op2 was round-tripped
        # (undo -> undo-the-undo) so op2's effect is LIVE again. undo(op1) must
        # still be blocked by op2 — net liveness, not "op2 was ever undone".
        # Without this, undo(op1) would silently clobber op2's live row.
        op1 = _note_op(db)  # add note n1
        op2 = _edit_note_op(db)  # edit the SAME row n1, later → blocks op1
        undo2 = UndoService(db).undo(op2, actor="cli")  # op2 effect removed
        UndoService(db).undo(undo2.undo_operation_id, actor="cli")  # op2 effect live
        with pytest.raises(UserError) as exc:
            UndoService(db).undo(op1, actor="cli")
        assert exc.value.code == error_codes.UNDO_CASCADE_BLOCKED
        assert exc.value.recovery_actions is not None
        blockers = [a.arguments["operation_id"] for a in exc.value.recovery_actions]
        assert op2 in blockers

    def test_undo_replays_in_reverse_write_order(self, db: Database) -> None:
        # Undo reverses rows in the reverse of their write order (so a future
        # parent-then-child insert undoes child-first). All rows in one operation
        # share occurred_at, so order hinges on the tiebreaker; the old code sorted
        # by the random audit_id. Force audit_id order opposite to write (rowid)
        # order and assert undo still replays newest-first.
        repo = TransactionTagsRepo(db)
        with operation() as op:
            for tag in ("a1", "a2", "a3"):
                repo.add(transaction_id="txn_1", tag=tag, actor="cli")
        rowids = [
            r[0]
            for r in db.execute(
                "SELECT rowid FROM app.audit_log WHERE operation_id = ? ORDER BY rowid",
                [op],
            ).fetchall()
        ]
        for rowid, audit_id in zip(rowids, ("z3", "z2", "z1"), strict=True):
            db.execute(
                "UPDATE app.audit_log SET audit_id = ? WHERE rowid = ?",
                [audit_id, rowid],
            )
        undo = UndoService(db).undo(op, actor="cli")
        undo_rows = db.execute(
            "SELECT before_value FROM app.audit_log "
            "WHERE operation_id = ? AND is_undo = TRUE ORDER BY rowid",
            [undo.undo_operation_id],
        ).fetchall()
        replayed = [json.loads(r[0])["tag"] for r in undo_rows]
        assert replayed == ["a3", "a2", "a1"]

    def test_marker_only_operation_refuses(self, db: Database) -> None:
        # A tag.rename matching zero transactions audits only the parent marker
        # (target_id=None) — no row mutations. Undo must refuse, not return a
        # phantom undo_operation_id that has no audit rows and can't be queried.
        with operation() as op:
            AuditService(db).record_audit_event(
                action="tag.rename",
                target=("app", "transaction_tags", None),
                before={"old_tag": "ghost"},
                after={"new_tag": "x", "row_count": 0},
                actor="cli",
            )
        with pytest.raises(UserError) as exc:
            UndoService(db).undo(op, actor="cli")
        assert exc.value.code == error_codes.RECOVERY_NO_PATH

    def test_cascade_ignores_same_table_different_schema(self, db: Database) -> None:
        # A later forward op on a same-named table in a DIFFERENT schema must not
        # block: the blocker join keys on (schema, table, id), like
        # _unresolvable_tables — not table+id alone.
        op = _tag_op(db, "a")  # app.transaction_tags, target_id "txn_1:a"
        with operation():
            AuditService(db).record_audit_event(
                action="manual.create",
                target=(
                    "raw",
                    "transaction_tags",
                    "txn_1:a",
                ),  # same table+id, diff schema
                before=None,
                after={"x": 1},
                actor="cli",
            )
        UndoService(db).undo(op, actor="cli")  # raw-schema row is not a blocker
        tags = db.execute("SELECT COUNT(*) FROM app.transaction_tags").fetchone()
        assert tags == (0,)

    def test_all_noop_rows_refuse(self, db: Database) -> None:
        # An operation whose every row is a no-op (before == after, e.g. a legacy
        # idempotent tag.add) reverses nothing. Refuse rather than mint a phantom
        # undo_operation_id that carries no audit rows.
        same = json.dumps({"transaction_id": "txn_1", "tag": "trip"})
        db.execute(
            "INSERT INTO app.audit_log "
            "(audit_id, actor, action, target_schema, target_table, target_id, "
            " before_value, after_value, operation_id) "
            "VALUES ('noop1','cli','tag.add','app','transaction_tags','txn_1', "
            " ?, ?, 'op_noop')",
            [same, same],
        )
        with pytest.raises(UserError) as exc:
            UndoService(db).undo("op_noop", actor="cli")
        assert exc.value.code == error_codes.RECOVERY_NO_PATH
        undo_rows = db.execute(
            "SELECT COUNT(*) FROM app.audit_log WHERE is_undo = TRUE"
        ).fetchone()
        assert undo_rows == (0,)  # no phantom undo operation written

    def test_partial_update_before_refuses(self, db: Database) -> None:
        # A legacy note.edit captured a partial before_value (note_id/text only).
        # The UPDATE-restore branch would silently partial-restore (leaving
        # transaction_id/author/created_at at current values); it must refuse.
        full_after = {
            "note_id": "n1",
            "transaction_id": "txn_1",
            "text": "new",
            "author": "cli",
            "created_at": "2026-05-24T00:00:00.000000Z",
        }
        db.execute(
            "INSERT INTO app.audit_log "
            "(audit_id, actor, action, target_schema, target_table, target_id, "
            " before_value, after_value, operation_id) "
            "VALUES ('legacy_upd','cli','note.edit','app','transaction_notes','n1', "
            " ?, ?, 'op_legacy_upd')",
            [json.dumps({"note_id": "n1", "text": "old"}), json.dumps(full_after)],
        )
        with pytest.raises(UserError) as exc:
            UndoService(db).undo("op_legacy_upd", actor="cli")
        assert exc.value.code == error_codes.RECOVERY_NO_PATH

    def test_partial_legacy_row_refuses_with_recovery_no_path(
        self, db: Database
    ) -> None:
        # A pre-PR note.delete captured only a partial before_value (no
        # transaction_id / created_at). undo_event's re-INSERT branch would hit a
        # raw DuckDB NOT NULL; instead it must refuse cleanly with RECOVERY_NO_PATH.
        db.execute(
            "INSERT INTO app.audit_log "
            "(audit_id, actor, action, target_schema, target_table, target_id, "
            " before_value, after_value, operation_id) "
            "VALUES ('legacy1','cli','note.delete','app','transaction_notes','n1', "
            " ?, NULL, 'op_legacy')",
            [json.dumps({"note_id": "n1", "text": "hi", "author": "cli"})],
        )
        with pytest.raises(UserError) as exc:
            UndoService(db).undo("op_legacy", actor="cli")
        assert exc.value.code == error_codes.RECOVERY_NO_PATH

    def test_unresolvable_with_blocker_still_lists_blocker(self, db: Database) -> None:
        # An op that touches BOTH a raw table (unresolvable) AND an app row a later
        # op modified (blocker) refuses with RECOVERY_NO_PATH but must still surface
        # the blocker in recovery_actions, not dead-end the agent.
        with operation() as op1:
            TransactionNotesRepo(db).add(
                transaction_id="txn_1", note_id="n1", text="a", actor="cli"
            )
            AuditService(db).record_audit_event(
                action="manual.create",
                target=("raw", "manual_transactions", "imp_1"),
                before=None,
                after={"row_count": 1},
                actor="cli",
            )
        op2 = _edit_note_op(db)  # edits n1 → blocker on op1's note row
        with pytest.raises(UserError) as exc:
            UndoService(db).undo(op1, actor="cli")
        assert exc.value.code == error_codes.RECOVERY_NO_PATH
        assert exc.value.recovery_actions is not None
        blockers = [a.arguments["operation_id"] for a in exc.value.recovery_actions]
        assert op2 in blockers

    def test_raw_target_is_not_undoable(self, db: Database) -> None:
        # A manual.create writes an audit row targeting raw.manual_transactions,
        # which no repo owns — undo must report recovery_no_path, not crash.
        with operation() as op:
            AuditService(db).record_audit_event(
                action="manual.create",
                target=("raw", "manual_transactions", "imp_1"),
                before=None,
                after={"row_count": 2},
                actor="cli",
            )
        with pytest.raises(UserError) as exc:
            UndoService(db).undo(op, actor="cli")
        assert exc.value.code == error_codes.RECOVERY_NO_PATH

    def test_undo_of_rename_targets_restored_key(self, db: Database) -> None:
        # A tag rename's undo restores the OLD composite key; the undo audit row's
        # target_id must be that restored key (txn_1:old), not the post-rename key
        # (txn_1:new), so cascade blocking scopes to the actually-restored row.
        tags = TransactionTagsRepo(db)
        with operation():
            tags.add(transaction_id="txn_1", tag="old", actor="cli")
        with operation() as rename_op:
            parent = AuditService(db).record_audit_event(
                action="tag.rename",
                target=("app", "transaction_tags", None),
                before={"old_tag": "old"},
                after={"new_tag": "new", "row_count": 1},
                actor="cli",
            )
            tags.rename_row(
                transaction_id="txn_1",
                old_tag="old",
                new_tag="new",
                actor="cli",
                parent_audit_id=parent.audit_id,
                in_outer_txn=False,
            )
        undo = UndoService(db).undo(rename_op, actor="cli")
        rows = db.execute(
            "SELECT target_id FROM app.audit_log WHERE operation_id = ? "
            "AND is_undo = TRUE AND target_id IS NOT NULL",
            [undo.undo_operation_id],
        ).fetchall()
        assert rows == [("txn_1:old",)]

    def test_rename_parent_marker_is_skipped(self, db: Database) -> None:
        # A cross-row tag.rename parent (target_id=None) is a marker, not a row
        # mutation — undo reverses only the per-row children.
        tags = TransactionTagsRepo(db)
        with operation():
            tags.add(transaction_id="txn_1", tag="old", actor="cli")
        with operation() as rename_op:
            parent = AuditService(db).record_audit_event(
                action="tag.rename",
                target=("app", "transaction_tags", None),
                before={"old_tag": "old"},
                after={"new_tag": "new", "row_count": 1},
                actor="cli",
            )
            tags.rename_row(
                transaction_id="txn_1",
                old_tag="old",
                new_tag="new",
                actor="cli",
                parent_audit_id=parent.audit_id,
                in_outer_txn=False,
            )
        result = UndoService(db).undo(rename_op, actor="cli")
        assert result.reversed_row_count == 1  # parent skipped, child reversed
        rows = db.execute(
            "SELECT tag FROM app.transaction_tags WHERE transaction_id = ?", ["txn_1"]
        ).fetchall()
        assert rows == [("old",)]


_SOURCE_SET_AT = datetime(2026, 1, 1, 9, 0, 0, tzinfo=UTC)


def _assert_restated_account_settings_once(restate: MagicMock, db: Database) -> None:
    restate.assert_called_once()
    (called_db, inputs), kwargs = restate.call_args
    assert called_db is db
    assert [t.full_name for t in inputs] == [ACCOUNT_SETTINGS.full_name]
    assert kwargs == {"committed_change": "undo"}


def _settings_set(db: Database, **overrides: Any) -> None:
    """One audited settings write for ``acc_choice`` with neutral defaults."""
    kwargs: dict[str, Any] = {
        "account_id": "acc_choice",
        "official_name": None,
        "last_four": None,
        "account_subtype": None,
        "holder_category": None,
        "currency_code": None,
        "credit_limit": None,
        "archived": False,
        "archived_at": None,
        "include_in_net_worth": True,
        "default_cost_basis_method": None,
        "investment_source_type": None,
        "investment_source_type_changed_at": None,
        "archived_changed_at": None,
        "currency_code_changed_at": None,
        "default_cost_basis_method_changed_at": None,
        "actor": "test",
    }
    kwargs.update(overrides)
    AccountSettingsRepo(db).set(**kwargs)


def _source_row(db: Database) -> tuple[str | None, datetime | None] | None:
    row = db.execute(
        "SELECT investment_source_type, investment_source_type_changed_at "
        "FROM app.account_settings WHERE account_id = 'acc_choice'"
    ).fetchone()
    return None if row is None else (row[0], row[1])


class TestUndoOfInvestmentSourceChoice:
    """An undo that moves the source stamps a new change time and restates."""

    def test_undo_of_a_source_change_advances_the_change_time(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            "moneybin.services.restate.restate_after_write", MagicMock()
        )
        _settings_set(db, official_name="Brokerage")
        with operation() as op:
            _settings_set(
                db,
                official_name="Brokerage",
                investment_source_type="manual",
                investment_source_type_changed_at=_SOURCE_SET_AT,
            )

        result = UndoService(db).undo(op, actor="test")

        source, changed_at = _source_row(db) or (None, None)
        assert source is None
        assert changed_at is not None and changed_at > _SOURCE_SET_AT
        audit = db.execute(
            "SELECT after_value FROM app.audit_log WHERE operation_id = ?",
            [result.undo_operation_id],
        ).fetchone()
        assert audit is not None
        stamped = json.loads(audit[0])["investment_source_type_changed_at"]
        assert datetime.fromisoformat(stamped) == changed_at

    @pytest.mark.parametrize("account_type", [None, "investment"])
    def test_undo_of_a_source_change_restates_account_settings(
        self, db: Database, monkeypatch: pytest.MonkeyPatch, account_type: str | None
    ) -> None:
        restate = MagicMock()
        monkeypatch.setattr("moneybin.services.restate.restate_after_write", restate)
        _settings_set(db, official_name="Brokerage")
        with operation() as op:
            _settings_set(
                db,
                official_name="Brokerage",
                investment_source_type="manual",
                account_type=account_type,
                investment_source_type_changed_at=_SOURCE_SET_AT,
            )

        UndoService(db).undo(op, actor="test")

        _assert_restated_account_settings_once(restate, db)

    def test_undo_of_an_unrelated_setting_leaves_the_change_time(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        restate = MagicMock()
        monkeypatch.setattr("moneybin.services.restate.restate_after_write", restate)
        _settings_set(
            db,
            official_name="Brokerage",
            investment_source_type="manual",
            investment_source_type_changed_at=_SOURCE_SET_AT,
        )
        with operation() as op:
            _settings_set(
                db,
                official_name="Renamed",
                investment_source_type="manual",
                investment_source_type_changed_at=_SOURCE_SET_AT,
            )

        UndoService(db).undo(op, actor="test")

        assert _source_row(db) == ("manual", _SOURCE_SET_AT)
        restate.assert_not_called()

    def test_undo_that_would_delete_a_source_choice_resets_the_row_instead(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        restate = MagicMock()
        monkeypatch.setattr("moneybin.services.restate.restate_after_write", restate)
        with operation() as op:
            _settings_set(
                db,
                official_name="Brokerage",
                archived=True,
                archived_at=date(2026, 1, 2),
                include_in_net_worth=False,
                investment_source_type="manual",
                investment_source_type_changed_at=_SOURCE_SET_AT,
            )

        result = UndoService(db).undo(op, actor="test")

        source, stamped = _source_row(db) or (None, None)
        assert source is None
        assert stamped is not None and stamped > _SOURCE_SET_AT
        row = db.execute(
            "SELECT official_name, archived, archived_at, include_in_net_worth "
            "FROM app.account_settings WHERE account_id = 'acc_choice'"
        ).fetchone()
        assert row == (None, False, None, True)
        assert result.reversed_row_count == 1
        _assert_restated_account_settings_once(restate, db)

    def test_the_reset_is_audited_as_the_row_that_remains_and_redo_restores_it(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            "moneybin.services.restate.restate_after_write", MagicMock()
        )
        with operation() as op:
            _settings_set(
                db,
                official_name="Brokerage",
                investment_source_type="manual",
                investment_source_type_changed_at=_SOURCE_SET_AT,
            )
        undo = UndoService(db).undo(op, actor="test")
        reset_stamp = (_source_row(db) or (None, None))[1]

        audit = db.execute(
            "SELECT after_value FROM app.audit_log WHERE operation_id = ? AND is_undo",
            [undo.undo_operation_id],
        ).fetchone()
        assert audit is not None
        after = json.loads(audit[0]) if isinstance(audit[0], str) else audit[0]
        assert after is not None
        assert after["official_name"] is None
        assert after["investment_source_type"] is None

        UndoService(db).undo(undo.undo_operation_id, actor="test")

        source, stamped = _source_row(db) or (None, None)
        assert source == "manual"
        assert stamped is not None and reset_stamp is not None
        assert stamped > reset_stamp
        name = db.execute(
            "SELECT official_name FROM app.account_settings "
            "WHERE account_id = 'acc_choice'"
        ).fetchone()
        assert name == ("Brokerage",)

    def test_undo_that_would_drop_an_established_change_time_resets_the_row(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            "moneybin.services.restate.restate_after_write", MagicMock()
        )
        with operation() as op_a:
            _settings_set(db, official_name="Brokerage")
        with operation() as op_b:
            _settings_set(
                db,
                official_name="Brokerage",
                investment_source_type="plaid",
                investment_source_type_changed_at=_SOURCE_SET_AT,
            )
        UndoService(db).undo(op_b, actor="test")
        source, stamped = _source_row(db) or (None, None)
        assert source is None and stamped is not None

        UndoService(db).undo(op_a, actor="test")

        # The type was already NULL, so the stamp is kept, not advanced.
        assert _source_row(db) == (None, stamped)

    def test_redo_of_a_reset_never_loses_the_change_time(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """First write has a NULL stamp; a later set and clear leaves stamp T."""
        monkeypatch.setattr(
            "moneybin.services.restate.restate_after_write", MagicMock()
        )
        with operation() as op_a:
            _settings_set(db, official_name="Brokerage")
        with operation() as op_b:
            _settings_set(
                db,
                official_name="Brokerage",
                investment_source_type="plaid",
                investment_source_type_changed_at=_SOURCE_SET_AT,
            )
        UndoService(db).undo(op_b, actor="test")
        _, stamp_t = _source_row(db) or (None, None)
        assert stamp_t is not None
        undo_a = UndoService(db).undo(op_a, actor="test")
        assert _source_row(db) == (None, stamp_t)

        UndoService(db).undo(undo_a.undo_operation_id, actor="test")

        assert _source_row(db) == (None, stamp_t)

    def test_a_restore_never_moves_the_change_time_backwards(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            "moneybin.services.restate.restate_after_write", MagicMock()
        )
        _settings_set(
            db,
            official_name="Brokerage",
            investment_source_type="manual",
            investment_source_type_changed_at=_SOURCE_SET_AT,
        )
        with operation() as op:
            _settings_set(
                db,
                official_name="Renamed",
                investment_source_type="manual",
                investment_source_type_changed_at=_SOURCE_SET_AT,
            )
        newer = _SOURCE_SET_AT.replace(year=_SOURCE_SET_AT.year + 1)
        db.execute(
            "UPDATE app.account_settings SET investment_source_type_changed_at = ? "
            "WHERE account_id = 'acc_choice'",
            [newer],
        )

        UndoService(db).undo(op, actor="test")

        assert _source_row(db) == ("manual", newer)

    def test_undo_of_a_never_chosen_first_write_still_deletes_the_row(
        self, db: Database
    ) -> None:
        with operation() as op:
            _settings_set(db, official_name="Brokerage")

        UndoService(db).undo(op, actor="test")

        assert _source_row(db) is None


def _archive_row(db: Database) -> tuple[bool, datetime | None] | None:
    row = db.execute(
        "SELECT archived, archived_changed_at "
        "FROM app.account_settings WHERE account_id = 'acc_choice'"
    ).fetchone()
    return None if row is None else (row[0], row[1])


class TestUndoOfArchive:
    """An undo that moves ``archived`` stamps a new archive change time.

    The change time feeds ``core.fct_transactions.updated_at``, because
    archiving moves ``is_categorizable`` on every row of the account.
    """

    def test_undo_of_an_archive_advances_the_change_time(self, db: Database) -> None:
        _settings_set(db, official_name="Checking")
        with operation() as op:
            _settings_set(
                db,
                official_name="Checking",
                archived=True,
                archived_at=date(2026, 1, 1),
                archived_changed_at=_SOURCE_SET_AT,
            )

        UndoService(db).undo(op, actor="test")

        archived, changed_at = _archive_row(db) or (None, None)
        assert archived is False
        assert changed_at is not None and changed_at > _SOURCE_SET_AT

    def test_undo_of_an_unrelated_setting_keeps_the_change_time(
        self, db: Database
    ) -> None:
        _settings_set(
            db,
            official_name="Checking",
            archived=True,
            archived_at=date(2026, 1, 1),
            archived_changed_at=_SOURCE_SET_AT,
        )
        with operation() as op:
            _settings_set(
                db,
                official_name="Renamed",
                archived=True,
                archived_at=date(2026, 1, 1),
                archived_changed_at=_SOURCE_SET_AT,
            )

        UndoService(db).undo(op, actor="test")

        assert _archive_row(db) == (True, _SOURCE_SET_AT)

    def test_undo_that_would_delete_an_archive_resets_the_row_instead(
        self, db: Database
    ) -> None:
        """Deleting the first write would unarchive without a change time."""
        with operation() as op:
            _settings_set(
                db,
                official_name="Checking",
                archived=True,
                archived_at=date(2026, 1, 1),
                archived_changed_at=_SOURCE_SET_AT,
            )

        UndoService(db).undo(op, actor="test")

        archived, changed_at = _archive_row(db) or (None, None)
        assert archived is False
        assert changed_at is not None and changed_at > _SOURCE_SET_AT


class TestHistory:
    """history() groups audit rows by operation, newest first, with undoability."""

    def test_groups_operations_newest_first(self, db: Database) -> None:
        op1 = _tag_op(db, "a")
        op2 = _note_and_tag_op(db)
        ops = UndoService(db).history()
        ids = [o.operation_id for o in ops]
        assert ids == [op2, op1]
        op2_summary = ops[0]
        assert op2_summary.row_count == 2
        assert set(op2_summary.tables) == {"transaction_notes", "transaction_tags"}
        assert op2_summary.can_undo is True

    def test_undone_operation_marked_not_undoable(self, db: Database) -> None:
        op = _tag_op(db, "a")
        UndoService(db).undo(op, actor="cli")
        summary = next(o for o in UndoService(db).history() if o.operation_id == op)
        assert summary.can_undo is False

    def test_excludes_undo_operations_by_default(self, db: Database) -> None:
        op = _tag_op(db, "a")
        undo = UndoService(db).undo(op, actor="cli")
        default_ids = [o.operation_id for o in UndoService(db).history()]
        assert undo.undo_operation_id not in default_ids
        all_ids = [o.operation_id for o in UndoService(db).history(include_undone=True)]
        assert undo.undo_operation_id in all_ids

    def test_filters_by_actor(self, db: Database) -> None:
        _tag_op(db, "a")  # actor="cli"
        with operation():
            TransactionTagsRepo(db).add(transaction_id="txn_1", tag="b", actor="mcp")
        cli_ops = UndoService(db).history(actor="cli")
        mcp_ops = UndoService(db).history(actor="mcp")
        assert cli_ops and all(o.actor == "cli" for o in cli_ops)
        assert mcp_ops and all(o.actor == "mcp" for o in mcp_ops)

    def test_filters_by_since(self, db: Database) -> None:
        _tag_op(db, "a")
        assert UndoService(db).history(since="2999-01-01") == []  # future → none
        assert UndoService(db).history(since="2000-01-01")  # past → all

    def test_blocked_operation_carries_blockers(self, db: Database) -> None:
        op1 = _note_op(db)  # add note n1
        op2 = _edit_note_op(db)  # edit the same row n1 → blocks op1
        summary = next(o for o in UndoService(db).history() if o.operation_id == op1)
        assert summary.can_undo is False
        assert summary.undo_blocked_by == [op2]


class TestMetrics:
    """undo() records its outcome and reversed-row count to Prometheus."""

    def _outcome(self, outcome: str) -> float:
        from prometheus_client import REGISTRY

        return (
            REGISTRY.get_sample_value("moneybin_audit_undo_total", {"outcome": outcome})
            or 0.0
        )

    def _rows(self) -> float:
        from prometheus_client import REGISTRY

        return (
            REGISTRY.get_sample_value("moneybin_audit_undo_rows_reversed_total") or 0.0
        )

    def test_success_increments_outcome_and_rows(self, db: Database) -> None:
        op = _note_and_tag_op(db)
        before_ok, before_rows = self._outcome("success"), self._rows()
        UndoService(db).undo(op, actor="cli")
        assert self._outcome("success") - before_ok == 1.0
        assert self._rows() - before_rows == 2.0

    def test_refusal_increments_its_outcome(self, db: Database) -> None:
        before = self._outcome("not_found")
        with pytest.raises(UserError):
            UndoService(db).undo("op_missing", actor="cli")
        assert self._outcome("not_found") - before == 1.0

    def test_in_loop_recovery_no_path_increments_outcome(self, db: Database) -> None:
        # A partial-capture row trips _require_capture INSIDE the reversal loop;
        # that failure path must still record an outcome, not vanish from metrics.
        import json

        db.execute(
            "INSERT INTO app.audit_log "
            "(audit_id, actor, action, target_schema, target_table, target_id, "
            " before_value, after_value, operation_id) "
            "VALUES ('legacy_m','cli','note.delete','app','transaction_notes','n9', "
            " ?, NULL, 'op_legacy_metric')",
            [json.dumps({"note_id": "n9", "text": "hi", "author": "cli"})],
        )
        before = self._outcome("no_path")
        with pytest.raises(UserError):
            UndoService(db).undo("op_legacy_metric", actor="cli")
        assert self._outcome("no_path") - before == 1.0

    def test_value_inadmissible_increments_its_outcome(self, db: Database) -> None:
        # A blank category (the shape #517's write path refuses, #547) trips
        # _require_admissible inside the reversal loop; that refusal must
        # record its own outcome, not fall through to "no_path" or vanish.
        from moneybin.repositories.user_categories_repo import UserCategoriesRepo

        repo = UserCategoriesRepo(db)
        with operation():
            category_id = repo.insert(category="   ", actor="user").target_id
        assert category_id is not None
        with operation() as delete_op:
            repo.delete(category_id, actor="user")
        before = self._outcome("value_inadmissible")
        with pytest.raises(UserError) as exc:
            UndoService(db).undo(delete_op, actor="user")
        assert exc.value.code == error_codes.UNDO_VALUE_INADMISSIBLE
        assert self._outcome("value_inadmissible") - before == 1.0
        # Populated recovery_actions, not an empty list beside a non-no_path
        # code (data-recovery-contract.md Resolved Design Decision 6).
        assert exc.value.recovery_actions is not None
        action = exc.value.recovery_actions[0]
        assert action.tool == "system_audit"
        assert action.arguments == {"view": "detail", "operation_id": delete_op}

    def test_confirmation_mismatch_increments_its_outcome(self, db: Database) -> None:
        """A stale preview is a refused undo, so its outcome cannot disappear."""
        op = _note_op(db)
        previewed_ids = tuple(
            event.audit_id for event in UndoService(db).get(op).events
        )
        with operation(op):
            AuditService(db).record_audit_event(
                action="note.preview_marker",
                target=("app", "transaction_notes", None),
                before=None,
                after={"reason": "appended after preview"},
                actor="test",
            )

        before = self._outcome("confirmation_mismatch")
        with pytest.raises(UserError) as exc:
            UndoService(db).undo(op, actor="cli", expected_audit_ids=previewed_ids)

        assert exc.value.code == error_codes.MUTATION_CONFIRMATION_MISMATCH
        assert self._outcome("confirmation_mismatch") - before == 1.0


class TestGet:
    """get() returns full before/after for each row, with undoability flags."""

    def test_returns_events_and_can_undo(self, db: Database) -> None:
        op = _note_and_tag_op(db)
        detail = UndoService(db).get(op)
        assert detail.operation_id == op
        assert len(detail.events) == 2
        assert detail.can_undo is True
        actions = {e.action for e in detail.events}
        assert actions == {"note.add", "tag.add"}
        assert detail.reversible_source_event_count == 2
        assert detail.source_tables == [
            "app.transaction_notes",
            "app.transaction_tags",
        ]

    def test_not_found_raises(self, db: Database) -> None:
        with pytest.raises(UserError) as exc:
            UndoService(db).get("op_missing")
        assert exc.value.code == error_codes.UNDO_OPERATION_NOT_FOUND

    def test_all_noop_not_undoable(self, db: Database) -> None:
        # An all-noop operation (every row before==after) is refused by undo();
        # get() must agree (can_undo=False), not advertise an undo that fails.
        same = json.dumps({"transaction_id": "txn_1", "tag": "trip"})
        db.execute(
            "INSERT INTO app.audit_log "
            "(audit_id, actor, action, target_schema, target_table, target_id, "
            " before_value, after_value, operation_id) "
            "VALUES ('noopg','cli','tag.add','app','transaction_tags','txn_1:trip', "
            " ?, ?, 'op_noopg')",
            [same, same],
        )
        detail = UndoService(db).get("op_noopg")
        assert detail.can_undo is False
        assert detail.undo_refusal_code == error_codes.RECOVERY_NO_PATH
        assert detail.undo_refusal_message == (
            "Operation 'op_noopg' has no net effect to reverse "
            "(all captured rows show before == after)."
        )

    def test_marker_only_not_undoable(self, db: Database) -> None:
        # A marker-only operation (tag.rename matching zero rows) is refused by
        # undo(); get() must agree (can_undo=False), not advertise an undo that
        # would immediately fail.
        with operation() as op:
            AuditService(db).record_audit_event(
                action="tag.rename",
                target=("app", "transaction_tags", None),
                before={"old_tag": "ghost"},
                after={"new_tag": "x", "row_count": 0},
                actor="cli",
            )
        detail = UndoService(db).get(op)
        assert detail.can_undo is False
        assert detail.undo_refusal_code == error_codes.RECOVERY_NO_PATH
        assert "only marker events" in (detail.undo_refusal_message or "")

    def test_get_refusal_does_not_record_a_mutation_outcome(self, db: Database) -> None:
        """Inspection projects undo's exact refusal without recording an undo."""
        from prometheus_client import REGISTRY

        with operation() as op:
            AuditService(db).record_audit_event(
                action="tag.rename",
                target=("app", "transaction_tags", None),
                before={"old_tag": "ghost"},
                after={"new_tag": "x", "row_count": 0},
                actor="cli",
            )
        before = (
            REGISTRY.get_sample_value(
                "moneybin_audit_undo_total", {"outcome": "no_path"}
            )
            or 0.0
        )

        detail = UndoService(db).get(op)

        after = (
            REGISTRY.get_sample_value(
                "moneybin_audit_undo_total", {"outcome": "no_path"}
            )
            or 0.0
        )
        assert detail.undo_refusal_code == error_codes.RECOVERY_NO_PATH
        assert detail.undo_refusal_message == (
            f"Operation {op!r} has no reversible row mutations "
            "(only marker events) — nothing to undo."
        )
        assert after == before


class TestUndoRefreshesPendingGauges:
    """Undoing a decision puts it back in the queue; the gauge must say so."""

    def test_undo_of_an_accepted_link_restores_the_pending_gauge(
        self, db: Database
    ) -> None:
        """The queue re-fills on undo and the gauge has to follow it back up.

        Every accept/reject path refreshes ``ACCOUNT_LINK_REVIEW_PENDING`` from a
        live count, but undo reverses through repos rather than the link service,
        so none of those refreshers ran on the way back. The proposal returned to
        ``pending`` while the gauge still read the post-accept value — and an
        under-reported review queue is the direction nothing else signals, since
        the operator's prompt to go look at it is the gauge.
        """
        create_core_tables(db)  # materializes core.dim_accounts
        _insert_dim_account(db, "prov1", "Provisional")
        _insert_dim_account(db, "cand1", "Candidate")
        link_dim_accounts(db, "cand1")
        _insert_source_native_link(db, "prov1")
        _insert_pending_decision(db, "dec1", "prov1", "cand1")
        refresh_account_link_pending_gauge(db)
        assert _pending_gauge() == 1

        with operation() as op:
            AccountLinksService(db, actor="cli").set(
                "dec1", target_account_id="cand1", decided_by="user"
            )
        assert _pending_gauge() == 0

        UndoService(db).undo(op, actor="cli")

        assert _decision_status(db, "dec1") == "pending"
        assert _pending_gauge() == 1

    def test_every_touched_repo_is_refreshed_once(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Once per distinct repo — not once per row, and not only the last one.

        A two-table operation is the case the account-link test above cannot
        see: it has one repo, so a call site that refreshed only the final repo,
        or re-refreshed per audit row, would pass it either way. The note+tag
        operation writes two rows through two repos.
        """
        refreshed: list[str] = []

        def _record(repo: BaseRepo) -> None:
            refreshed.append(type(repo).__name__)

        monkeypatch.setattr(BaseRepo, "refresh_pending_gauge", _record)

        UndoService(db).undo(_note_and_tag_op(db), actor="cli")

        assert sorted(refreshed) == ["TransactionNotesRepo", "TransactionTagsRepo"]


if __name__ == "__main__":
    pytest.main([__file__, "-v"])


@pytest.mark.parametrize(
    "column",
    [
        "investment_source_type_changed_at",
        "archived_changed_at",
    ],
)
def test_account_settings_rejects_naive_change_stamps_before_mutation(
    db: Database,
    column: str,
) -> None:
    _settings_set(db, official_name="Original")
    before = db.execute("SELECT * FROM app.account_settings").fetchall()
    audit_before = db.execute("SELECT COUNT(*) FROM app.audit_log").fetchone()
    with pytest.raises(ValueError, match="explicit UTC offset"):
        _settings_set(db, official_name="Changed", **{column: datetime(2024, 7, 1, 12)})
    assert db.execute("SELECT * FROM app.account_settings").fetchall() == before
    assert db.execute("SELECT COUNT(*) FROM app.audit_log").fetchone() == audit_before


def test_account_settings_normalizes_aware_change_stamps_without_moving_dates(
    db: Database,
) -> None:
    stamp = datetime(2024, 7, 1, 23, tzinfo=timezone(timedelta(hours=-4)))
    _settings_set(
        db,
        investment_source_type="manual",
        archived=True,
        investment_source_type_changed_at=stamp,
        archived_changed_at=stamp,
        archived_at=date(2024, 7, 1),
    )
    assert db.execute(
        "SELECT investment_source_type_changed_at, archived_changed_at, archived_at "
        "FROM app.account_settings"
    ).fetchone() == (
        datetime(2024, 7, 2, 3, tzinfo=UTC),
        datetime(2024, 7, 2, 3, tzinfo=UTC),
        date(2024, 7, 1),
    )


def test_undo_history_emits_canonical_utc_and_pages_offset_ties(db: Database) -> None:
    """Operation output and continuation refer to the same absolute instant."""
    db.execute("SET TimeZone = 'America/New_York'")
    op = _tag_op(db, "utc")
    db.execute(
        "UPDATE app.audit_log SET occurred_at = TIMESTAMPTZ '2026-10-01 09:00:00-04:00' WHERE operation_id = ?",
        [op],
    )
    service = UndoService(db)
    rows = service.history(snapshot=("2026-10-01T13:00:00Z", op))
    assert len(rows) == 1
    assert rows[0].occurred_at == "2026-10-01T13:00:00.000000Z"
    assert service.history_count(snapshot=("2026-10-01T13:00:00Z", op)) == 1
    assert service.history(after=("2026-10-01T13:00:00Z", op)) == []


class TestAppConsentIsNeverRestored:
    """Undo is open to agents, so it must not give an AI app its consent back."""

    @staticmethod
    def _revoked(db: Database, recipient_kind: str) -> str:
        repo = ConsentRepo(db)
        grant: dict[str, Any] = {
            "feature_category": "mcp-data-sharing",
            "backend": "remote:claude-ai",
            "actor": "test",
            "recipient_kind": recipient_kind,
        }
        repo.grant(consent_mode=ConsentMode.PERSISTENT, grant_prompt="p", **grant)
        with operation() as op:
            repo.revoke(**grant)
        return op

    def test_undoing_an_app_revocation_is_refused(self, db: Database) -> None:
        op = self._revoked(db, "ai_host")

        summary = UndoService(db).get(op)
        with pytest.raises(UserError):
            UndoService(db).undo(op, actor="mcp")

        assert summary.can_undo is False
        assert ConsentRepo(db).list_active() == []

    def test_the_repo_refuses_on_its_own(self, db: Database) -> None:
        """The service refusal is a preview; this is the guard every caller meets."""
        op = self._revoked(db, "ai_host")
        event = AuditService(db).events_for_operation(op)[0]

        with pytest.raises(UserError) as refused:
            ConsentRepo(db).undo_event(event, actor="mcp")

        assert refused.value.code == error_codes.PRIVACY_CONSENT_GRANT_NOT_ALLOWED
        assert ConsentRepo(db).list_active() == []

    def test_a_backend_revocation_can_still_be_undone(self, db: Database) -> None:
        op = self._revoked(db, "ai_backend")

        UndoService(db).undo(op, actor="cli")

        assert len(ConsentRepo(db).list_active()) == 1
