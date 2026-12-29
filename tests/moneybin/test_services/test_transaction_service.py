# tests/moneybin/test_services/test_transaction_service.py
"""Tests for TransactionService."""

from __future__ import annotations

from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock

import pytest

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.privacy.payloads.transactions import NotePayload
from moneybin.protocol.write_contracts import (
    AnnotationRequest,
    NoteAdd,
    NoteDelete,
    NoteEdit,
    SplitsSet,
    SplitTarget,
    TagRename,
    TagsSet,
)
from moneybin.repositories.import_log_repo import ImportLogRepo
from moneybin.services._validators import CATEGORY_NAME_MAX_LEN, InvalidSlugError
from moneybin.services.audit_service import AuditService
from moneybin.services.categorization import CategorizationService
from moneybin.services.categorization.applier import MatchApplier
from moneybin.services.transaction_service import (
    ManualBatchResult,
    ManualEntryRawResult,
    Split,
    TagRenameResult,
    TransactionService,
)
from tests.moneybin.db_helpers import (
    add_user_categories,
    create_core_tables_raw,
    link_dim_accounts,
)


@pytest.fixture()
def transaction_db(db: Database) -> Database:
    """Return a Database with core + app tables and test transactions."""
    conn = db.conn
    create_core_tables_raw(conn)

    # Insert test transactions across multiple months (used by tags rename and other tests)
    conn.execute("""
        INSERT INTO core.fct_transactions (
            transaction_id, account_id, transaction_date, amount,
            amount_absolute, transaction_direction, description,
            transaction_type, is_pending, currency_code, source_type,
            source_extracted_at, loaded_at,
            transaction_year, transaction_month, transaction_day,
            transaction_day_of_week, transaction_year_month,
            transaction_year_quarter
        ) VALUES
        ('T1', 'A1', '2026-04-10', -50.00, 50.00, 'expense',
         'Coffee Shop', 'DEBIT', false, 'USD', 'ofx',
         '2026-04-10', CURRENT_TIMESTAMP,
         2026, 4, 10, 3, '2026-04', '2026-Q2'),
        ('T2', 'A1', '2026-04-15', 5000.00, 5000.00, 'income',
         'Employer Inc', 'CREDIT', false, 'USD', 'ofx',
         '2026-04-15', CURRENT_TIMESTAMP,
         2026, 4, 15, 1, '2026-04', '2026-Q2'),
        ('T3', 'A1', '2026-03-10', -50.00, 50.00, 'expense',
         'Coffee Shop', 'DEBIT', false, 'USD', 'ofx',
         '2026-03-10', CURRENT_TIMESTAMP,
         2026, 3, 10, 1, '2026-03', '2026-Q1'),
        ('T4', 'A1', '2026-02-10', -50.00, 50.00, 'expense',
         'Coffee Shop', 'DEBIT', false, 'USD', 'ofx',
         '2026-02-10', CURRENT_TIMESTAMP,
         2026, 2, 10, 1, '2026-02', '2026-Q1')
    """)  # test input, not executing SQL

    # Categorize one transaction
    conn.execute("""
        INSERT INTO app.transaction_categories
            (transaction_id, category, subcategory, categorized_at,
             categorized_by)
        VALUES
        ('T1', 'Food & Drink', 'Coffee Shops', CURRENT_TIMESTAMP, 'user')
    """)  # test input, not executing SQL

    return db


def _mirror_fct_ids_into_matched(db: Database) -> None:
    """Seed the curation resolver's liveness oracle with the fact's id set.

    Resolution reads ``prep.int_transactions__matched`` (production: the same
    id set as ``core.fct_transactions``) and passes ids through unchanged when
    it is absent, so a test of resolution needs it present.
    """
    db.execute("CREATE SCHEMA IF NOT EXISTS prep")
    db.execute(
        "CREATE TABLE IF NOT EXISTS prep.int_transactions__matched "
        "(transaction_id VARCHAR)"
    )
    db.execute(
        "INSERT INTO prep.int_transactions__matched "
        "SELECT transaction_id FROM core.fct_transactions"
    )


class TestEmptyResults:
    """Tests for service behavior with no data in tables."""

    @pytest.fixture()
    def empty_db(self, db: Database) -> Database:
        create_core_tables_raw(db.conn)
        return db

    @pytest.mark.unit
    def test_get_empty_db(self, empty_db: Database) -> None:
        from moneybin.services.transaction_service import TransactionGetResult

        service = TransactionService(empty_db)
        result = service.get()
        assert isinstance(result, TransactionGetResult)
        assert result.transactions == []
        assert result.next_cursor is None


class TestAnnotationBatches:
    """Tests for atomic declarative transaction annotation batches."""

    @pytest.mark.unit
    def test_apply_annotations_preflights_before_mutating_any_target(
        self, transaction_db: Database
    ) -> None:
        service = TransactionService(transaction_db)

        with pytest.raises(UserError, match="transaction reference"):
            service.apply_annotations(
                [
                    NoteAdd(kind="note_add", transaction_id="T1", text="trip"),
                    TagsSet(kind="tags_set", transaction_id="UNKNOWN", tags=["x"]),
                ],
                actor="mcp",
                operation_id="op_annotation_batch",
            )

        assert service.list_notes("T1") == []
        assert service.list_tags("T1") == []
        audit_count = transaction_db.conn.execute(
            "SELECT COUNT(*) FROM app.audit_log WHERE operation_id = ?",
            ["op_annotation_batch"],
        ).fetchone()
        assert audit_count == (0,)

    @pytest.mark.unit
    def test_apply_annotations_allows_empty_splits_to_clear_target_state(
        self, transaction_db: Database
    ) -> None:
        service = TransactionService(transaction_db)
        service.add_split("T1", Decimal("-50"), actor="mcp")

        result = service.apply_annotations(
            [SplitsSet(kind="splits_set", transaction_id="T1", splits=[])],
            actor="mcp",
            operation_id="op_annotation_clear_splits",
        )

        assert result.outcomes[0].changed is True
        assert service.list_splits("T1") == []

    @pytest.mark.unit
    def test_apply_annotations_clears_existing_orphan_note_and_tags(
        self, transaction_db: Database
    ) -> None:
        transaction_db.conn.execute(
            """
            INSERT INTO app.transaction_notes
                (note_id, transaction_id, text, author)
            VALUES ('orphan_note', 'MISSING', 'old', 'test')
            """
        )
        transaction_db.conn.execute(
            """
            INSERT INTO app.transaction_tags
                (transaction_id, tag, applied_by)
            VALUES ('MISSING', 'old', 'test')
            """
        )
        service = TransactionService(transaction_db)

        result = service.apply_annotations(
            [
                NoteDelete(kind="note_delete", note_id="orphan_note"),
                TagsSet(kind="tags_set", transaction_id="MISSING", tags=[]),
            ],
            actor="mcp",
            operation_id="op_orphan_cleanup",
        )

        assert [outcome.changed for outcome in result.outcomes] == [True, True]
        assert service.list_notes("MISSING") == []
        assert service.list_tags("MISSING") == []

    @pytest.mark.unit
    def test_apply_annotations_clears_existing_orphan_splits(
        self, transaction_db: Database
    ) -> None:
        """``SplitsSet`` with an empty desired list stays permissive on a dead id.

        Mirrors ``test_apply_annotations_clears_existing_orphan_note_and_tags``
        for splits: the add-vs-remove asymmetry applies uniformly across every
        curation kind the batch surface carries.
        """
        transaction_db.conn.execute(
            """
            INSERT INTO app.transaction_splits
                (split_id, transaction_id, amount, ord, created_by)
            VALUES ('orphan_split', 'MISSING', -5.00, 0, 'test')
            """
        )
        service = TransactionService(transaction_db)

        result = service.apply_annotations(
            [SplitsSet(kind="splits_set", transaction_id="MISSING", splits=[])],
            actor="mcp",
            operation_id="op_orphan_cleanup_splits",
        )

        assert result.outcomes[0].changed is True
        assert service.list_splits("MISSING") == []

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "annotation_request",
        [
            NoteAdd(kind="note_add", transaction_id="MISSING", text="new"),
            TagsSet(kind="tags_set", transaction_id="MISSING", tags=["new"]),
        ],
    )
    def test_apply_annotations_rejects_creating_orphan_state(
        self,
        transaction_db: Database,
        annotation_request: AnnotationRequest,
    ) -> None:
        with pytest.raises(UserError) as exc:
            TransactionService(transaction_db).apply_annotations(
                [annotation_request],
                actor="mcp",
                operation_id="op_orphan_create",
            )

        assert exc.value.code == "transaction_reference_not_found"

    @pytest.mark.unit
    def test_apply_annotations_rejects_unknown_note_delete(
        self, transaction_db: Database
    ) -> None:
        with pytest.raises(UserError) as exc:
            TransactionService(transaction_db).apply_annotations(
                [NoteDelete(kind="note_delete", note_id="MISSING")],
                actor="mcp",
                operation_id="op_orphan_missing",
            )

        assert exc.value.code == "transaction_note_not_found"

    @pytest.mark.unit
    def test_note_add_preserves_thread_and_returns_created_note_id(
        self, transaction_db: Database
    ) -> None:
        service = TransactionService(transaction_db)
        first = service.add_note("T1", "first", actor="test")
        second = service.add_note("T1", "second", actor="test")

        result = service.apply_annotations(
            [NoteAdd(kind="note_add", transaction_id="T1", text="third")],
            actor="mcp",
            operation_id="op_note_add",
        )

        notes = service.list_notes("T1")
        assert [note.text for note in notes] == ["first", "second", "third"]
        assert [note.note_id for note in notes[:2]] == [first.note_id, second.note_id]
        assert result.outcomes[0].target_ids == (notes[2].note_id,)

    @pytest.mark.unit
    def test_note_edit_preserves_sibling_and_note_identity(
        self, transaction_db: Database
    ) -> None:
        service = TransactionService(transaction_db)
        first = service.add_note("T1", "first", actor="test")
        sibling = service.add_note("T1", "sibling", actor="test")

        result = service.apply_annotations(
            [NoteEdit(kind="note_edit", note_id=first.note_id, text="edited")],
            actor="mcp",
            operation_id="op_note_edit",
        )

        notes = service.list_notes("T1")
        assert [(note.note_id, note.text) for note in notes] == [
            (first.note_id, "edited"),
            (sibling.note_id, "sibling"),
        ]
        assert result.outcomes[0].target_ids == (first.note_id,)

    @pytest.mark.unit
    def test_note_delete_removes_only_addressed_note(
        self, transaction_db: Database
    ) -> None:
        service = TransactionService(transaction_db)
        deleted = service.add_note("T1", "delete me", actor="test")
        sibling = service.add_note("T1", "keep me", actor="test")

        service.apply_annotations(
            [NoteDelete(kind="note_delete", note_id=deleted.note_id)],
            actor="mcp",
            operation_id="op_note_delete",
        )

        assert [(note.note_id, note.text) for note in service.list_notes("T1")] == [
            (sibling.note_id, "keep me")
        ]

    @pytest.mark.unit
    def test_multiple_note_adds_to_one_transaction_are_composable(
        self, transaction_db: Database
    ) -> None:
        service = TransactionService(transaction_db)

        result = service.apply_annotations(
            [
                NoteAdd(kind="note_add", transaction_id="T1", text="first"),
                NoteAdd(kind="note_add", transaction_id="T1", text="second"),
            ],
            actor="mcp",
            operation_id="op_note_adds",
        )

        notes_by_id = {note.note_id: note.text for note in service.list_notes("T1")}
        outcome_ids = [outcome.target_ids[0] for outcome in result.outcomes]
        assert [notes_by_id[note_id] for note_id in outcome_ids] == [
            "first",
            "second",
        ]
        assert len(set(outcome_ids)) == 2

    @pytest.mark.unit
    def test_overlapping_note_mutations_are_rejected_before_write(
        self, transaction_db: Database
    ) -> None:
        service = TransactionService(transaction_db)
        note = service.add_note("T1", "original", actor="test")

        with pytest.raises(UserError) as exc:
            service.apply_annotations(
                [
                    NoteEdit(kind="note_edit", note_id=note.note_id, text="edited"),
                    NoteDelete(kind="note_delete", note_id=note.note_id),
                ],
                actor="mcp",
                operation_id="op_note_overlap",
            )

        assert exc.value.code == "mutation_invalid_input"
        assert service.list_notes("T1")[0].text == "original"

    @pytest.mark.unit
    def test_apply_annotations_rejects_empty_and_all_noop_batches(
        self, transaction_db: Database
    ) -> None:
        service = TransactionService(transaction_db)

        with pytest.raises(UserError) as empty:
            service.apply_annotations(
                [], actor="mcp", operation_id="op_annotation_empty"
            )
        assert empty.value.code == "mutation_nothing_to_do"

        with pytest.raises(UserError) as noop:
            service.apply_annotations(
                [TagsSet(kind="tags_set", transaction_id="T1", tags=[])],
                actor="mcp",
                operation_id="op_annotation_noop",
            )
        assert noop.value.code == "mutation_nothing_to_do"

    @pytest.mark.unit
    def test_apply_annotations_rejects_composed_tag_targets(
        self, transaction_db: Database
    ) -> None:
        service = TransactionService(transaction_db)
        service.add_tags("T1", ["food"], actor="mcp")

        with pytest.raises(UserError, match="overlap"):
            service.apply_annotations(
                [
                    TagsSet(kind="tags_set", transaction_id="T1", tags=["travel"]),
                    TagRename(kind="tag_rename", old_name="food", new_name="dining"),
                ],
                actor="mcp",
                operation_id="op_annotation_overlap",
            )
        assert service.list_tags("T1") == ["food"]

    @pytest.mark.unit
    def test_apply_annotations_allows_noop_rename_before_independent_tag_set(
        self, transaction_db: Database
    ) -> None:
        service = TransactionService(transaction_db)

        result = service.apply_annotations(
            [
                TagRename(kind="tag_rename", old_name="food", new_name="dining"),
                TagsSet(kind="tags_set", transaction_id="T1", tags=["dining"]),
            ],
            actor="mcp",
            operation_id="op_annotation_noop_rename",
        )

        assert [outcome.changed for outcome in result.outcomes] == [False, True]
        assert service.list_tags("T1") == ["dining"]

    @pytest.mark.unit
    def test_apply_annotations_rejects_tag_set_that_creates_later_rename_source(
        self, transaction_db: Database
    ) -> None:
        service = TransactionService(transaction_db)

        with pytest.raises(UserError, match="overlap"):
            service.apply_annotations(
                [
                    TagsSet(kind="tags_set", transaction_id="T1", tags=["food"]),
                    TagRename(
                        kind="tag_rename",
                        old_name="food",
                        new_name="dining",
                    ),
                ],
                actor="mcp",
                operation_id="op_annotation_created_rename_source",
            )

        assert service.list_tags("T1") == []
        assert (
            AuditService(transaction_db).events_for_operation(
                "op_annotation_created_rename_source"
            )
            == []
        )

    @pytest.mark.unit
    def test_apply_annotations_rejects_rename_chain_resolved_from_initial_state(
        self, transaction_db: Database
    ) -> None:
        service = TransactionService(transaction_db)
        service.add_tags("T1", ["food"], actor="mcp")

        with pytest.raises(UserError, match="overlap"):
            service.apply_annotations(
                [
                    TagRename(
                        kind="tag_rename",
                        old_name="food",
                        new_name="dining",
                    ),
                    TagRename(
                        kind="tag_rename",
                        old_name="dining",
                        new_name="travel",
                    ),
                ],
                actor="mcp",
                operation_id="op_annotation_rename_chain",
            )

        assert service.list_tags("T1") == ["food"]

    @pytest.mark.unit
    def test_apply_annotations_rejects_rename_before_dependent_tag_set(
        self, transaction_db: Database
    ) -> None:
        service = TransactionService(transaction_db)
        service.add_tags("T1", ["food"], actor="mcp")

        with pytest.raises(UserError, match="overlap"):
            service.apply_annotations(
                [
                    TagRename(
                        kind="tag_rename",
                        old_name="food",
                        new_name="dining",
                    ),
                    TagsSet(
                        kind="tags_set",
                        transaction_id="T1",
                        tags=["dining", "travel"],
                    ),
                ],
                actor="mcp",
                operation_id="op_annotation_rename_then_tags",
            )

        assert service.list_tags("T1") == ["food"]

    @pytest.mark.unit
    def test_apply_annotations_allows_tag_set_unrelated_to_later_rename_effect(
        self, transaction_db: Database
    ) -> None:
        service = TransactionService(transaction_db)
        service.add_tags("T1", ["food"], actor="mcp")

        result = service.apply_annotations(
            [
                TagsSet(
                    kind="tags_set",
                    transaction_id="T1",
                    tags=["food", "travel"],
                ),
                TagRename(
                    kind="tag_rename",
                    old_name="food",
                    new_name="dining",
                ),
            ],
            actor="mcp",
            operation_id="op_annotation_unrelated_tag_effect",
        )

        assert [outcome.changed for outcome in result.outcomes] == [True, True]
        assert service.list_tags("T1") == ["dining", "travel"]

    @pytest.mark.unit
    def test_apply_annotations_rolls_back_base_exception(
        self, transaction_db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        service = TransactionService(transaction_db)

        def interrupt(**_kwargs: object) -> None:
            raise KeyboardInterrupt

        monkeypatch.setattr(
            service._tags_repo,  # pyright: ignore[reportPrivateUsage]
            "add",
            interrupt,
        )
        with pytest.raises(KeyboardInterrupt):
            service.apply_annotations(
                [
                    NoteAdd(kind="note_add", transaction_id="T1", text="trip"),
                    TagsSet(kind="tags_set", transaction_id="T2", tags=["travel"]),
                ],
                actor="mcp",
                operation_id="op_annotation_interrupt",
            )
        assert service.list_notes("T1") == []
        assert (
            AuditService(transaction_db).events_for_operation("op_annotation_interrupt")
            == []
        )

    @pytest.mark.unit
    def test_apply_annotations_repairs_canonical_split_category_id(
        self, transaction_db: Database
    ) -> None:
        from tests.moneybin.db_helpers import seed_categories_view

        seed_categories_view(transaction_db)
        transaction_db.conn.execute(
            """
            INSERT INTO app.transaction_splits (
                split_id, transaction_id, amount, category, subcategory,
                category_id, note, ord, created_by
            ) VALUES ('split_old', 'T1', -50, 'Food & Drink', NULL,
                      NULL, NULL, 0, 'test')
            """
        )

        result = TransactionService(transaction_db).apply_annotations(
            [
                SplitsSet(
                    kind="splits_set",
                    transaction_id="T1",
                    splits=[
                        SplitTarget(amount=Decimal("-50"), category="Food & Drink")
                    ],
                )
            ],
            actor="mcp",
            operation_id="op_annotation_category_repair",
        )

        assert result.outcomes[0].changed is True
        row = transaction_db.conn.execute(
            "SELECT category_id FROM app.transaction_splits WHERE transaction_id = ?",
            ["T1"],
        ).fetchone()
        assert row == ("FND",)

    @pytest.mark.unit
    def test_set_splits_refuses_a_blank_category(
        self, transaction_db: Database
    ) -> None:
        """The granular arm takes untyped dicts, so Pydantic never sees them.

        ``SplitsSet`` reaches ``_prepare_splits_set`` through ``SplitTarget``,
        which already refuses a whitespace-only category. ``set_splits`` reaches
        the same code from ``list[dict[str, Any]]`` and validated only
        ``amount``, so the guard that existed on one arm was absent on the
        other.
        """
        with pytest.raises(UserError, match=r"splits\[0\]\.category must be non-empty"):
            TransactionService(transaction_db).set_splits(
                "T1",
                [{"amount": Decimal("-50"), "category": "   "}],
                actor="cli",
            )

    @pytest.mark.unit
    def test_set_splits_refuses_a_blank_subcategory(
        self, transaction_db: Database
    ) -> None:
        """`subcategory` is the same column class and takes the same rule.

        Staging nulls a blank one out alongside `category`, and V054 backfills
        both, so a blank reaching the write path would be the one place the
        three disagree. The message names `subcategory`, not `category` — a
        caller told the wrong field name looks at the wrong flag.
        """
        with pytest.raises(
            UserError, match=r"splits\[0\]\.subcategory must be non-empty"
        ):
            TransactionService(transaction_db).set_splits(
                "T1",
                [{"amount": Decimal("-50"), "category": "Food", "subcategory": " "}],
                actor="cli",
            )

    @pytest.mark.unit
    def test_set_splits_refuses_a_non_string_category(
        self, transaction_db: Database
    ) -> None:
        """A wrong-typed category is a bad request, not an internal error.

        The granular arm builds its targets from `list[dict[str, Any]]` and
        already type-checks `amount` before use; `category` reached
        `validate_category_text` unchecked, where `.strip()` raised
        `AttributeError` — a crash rather than the refusal the caller can act
        on. The message names the offending index the way the sibling `amount`
        check does, so a caller with several splits knows which one to fix.
        """
        with pytest.raises(
            UserError, match=r"splits\[0\]\.category must be str"
        ) as exc:
            TransactionService(transaction_db).set_splits(
                "T1",
                [{"amount": Decimal("-50"), "category": 123}],
                actor="cli",
            )
        assert exc.value.code == error_codes.TRANSACTION_INVALID_INPUT

    @pytest.mark.unit
    def test_set_splits_refuses_an_over_long_category(
        self, transaction_db: Database
    ) -> None:
        """The length half of `validate_category_text`, on the granular arm.

        `CATEGORY_NAME_MAX_LEN` matches the MCP `CategoryName` field, so the
        two paths agree on the ceiling as well as on blank. Only the blank
        branch was exercised before, so a regression that dropped or
        mis-compared this branch would have passed the suite.
        """
        with pytest.raises(
            UserError,
            match=rf"splits\[0\]\.category exceeds {CATEGORY_NAME_MAX_LEN} chars",
        ):
            TransactionService(transaction_db).set_splits(
                "T1",
                [
                    {
                        "amount": Decimal("-50"),
                        "category": "x" * (CATEGORY_NAME_MAX_LEN + 1),
                    }
                ],
                actor="cli",
            )

    @pytest.mark.unit
    def test_set_splits_refuses_a_subcategory_without_a_category(
        self, transaction_db: Database
    ) -> None:
        """A subcategory is a child of a category, on every surface.

        `write_contracts.SplitTarget._validate_category_hierarchy` refuses this
        on MCP, and V054 now cascades the same rule onto legacy rows — so the
        granular arm was the one place the pair could still be written.
        """
        with pytest.raises(
            UserError, match=r"splits\[0\]\.subcategory requires a category"
        ):
            TransactionService(transaction_db).set_splits(
                "T1",
                [{"amount": Decimal("-50"), "subcategory": "Coffee"}],
                actor="cli",
            )

    @pytest.mark.unit
    def test_set_splits_keeps_a_category_at_the_limit(
        self, transaction_db: Database
    ) -> None:
        """The boundary's other side: exactly the limit is allowed.

        Without this, `>` could become `>=` and the refusal test above would
        still pass.
        """
        add_user_categories(transaction_db, "x" * CATEGORY_NAME_MAX_LEN)
        TransactionService(transaction_db).set_splits(
            "T1",
            [{"amount": Decimal("-50"), "category": "x" * CATEGORY_NAME_MAX_LEN}],
            actor="cli",
        )


class TestNotes:
    """Tests for TransactionService note operations (multi-note shape)."""

    @pytest.fixture()
    def audit_service(self, transaction_db: Database) -> AuditService:
        return AuditService(transaction_db)

    @pytest.fixture()
    def txn_service(
        self, transaction_db: Database, audit_service: AuditService
    ) -> TransactionService:
        return TransactionService(transaction_db, audit=audit_service)

    @pytest.fixture()
    def sample_transaction_id(self) -> str:
        # T1 is inserted by the transaction_db fixture
        return "T1"

    @pytest.mark.unit
    def test_add_note_writes_row_and_emits_audit(
        self,
        txn_service: TransactionService,
        audit_service: AuditService,
        sample_transaction_id: str,
    ) -> None:
        note = txn_service.add_note(
            sample_transaction_id, "checked statement", actor="cli"
        )
        assert isinstance(note, NotePayload)
        assert note.note_id and len(note.note_id) == 12
        assert note.transaction_id == sample_transaction_id
        assert note.text == "checked statement"
        assert note.author == "cli"
        assert note.created_at  # populated from DB default

        events = audit_service.list_events(
            action_pattern="note.add", target_id=note.note_id
        )
        assert len(events) == 1
        # Full-row capture (Invariant 10 Req 4 / REC-PR3 DN1), not a partial dict.
        after = events[0].after_value
        assert after is not None
        assert after["note_id"] == note.note_id
        assert after["transaction_id"] == sample_transaction_id
        assert after["text"] == "checked statement"
        assert after["author"] == "cli"
        assert "created_at" in after
        assert events[0].before_value is None
        assert events[0].target_table == "transaction_notes"
        assert events[0].target_schema == "app"

    @pytest.mark.unit
    def test_add_note_rejects_overlong_text(
        self, txn_service: TransactionService, sample_transaction_id: str
    ) -> None:
        with pytest.raises(ValueError):
            txn_service.add_note(sample_transaction_id, "x" * 2001, actor="cli")

    @pytest.mark.unit
    def test_add_note_rejects_empty_text(
        self, txn_service: TransactionService, sample_transaction_id: str
    ) -> None:
        with pytest.raises(ValueError):
            txn_service.add_note(sample_transaction_id, "", actor="cli")

    @pytest.mark.unit
    def test_edit_note_updates_text_and_emits_audit(
        self,
        txn_service: TransactionService,
        audit_service: AuditService,
        sample_transaction_id: str,
    ) -> None:
        note = txn_service.add_note(sample_transaction_id, "v1", actor="cli")
        edited = txn_service.edit_note(note.note_id, "v2", actor="cli")
        assert edited.text == "v2"
        assert edited.note_id == note.note_id
        events = audit_service.list_events(action_pattern="note.edit")
        assert len(events) == 1
        # Full-row before/after (DN1) — not just the changed {text}.
        assert events[0].before_value is not None
        assert events[0].before_value["text"] == "v1"
        assert events[0].after_value is not None
        assert events[0].after_value["text"] == "v2"
        assert events[0].after_value["note_id"] == note.note_id
        assert events[0].target_id == note.note_id  # row-grain: entity PK

    @pytest.mark.unit
    def test_edit_note_missing_raises_lookup(
        self, txn_service: TransactionService
    ) -> None:
        with pytest.raises(LookupError):
            txn_service.edit_note("doesnotexist", "anything", actor="cli")

    @pytest.mark.unit
    def test_delete_note_emits_audit_with_after_null(
        self,
        txn_service: TransactionService,
        audit_service: AuditService,
        sample_transaction_id: str,
    ) -> None:
        note = txn_service.add_note(sample_transaction_id, "doomed", actor="mcp")
        txn_service.delete_note(note.note_id, actor="mcp")
        events = audit_service.list_events(action_pattern="note.delete")
        assert len(events) == 1
        assert events[0].after_value is None
        # Full prior row captured (DN1).
        before = events[0].before_value
        assert before is not None
        assert before["note_id"] == note.note_id
        assert before["text"] == "doomed"
        assert before["author"] == "mcp"
        assert events[0].target_id == note.note_id  # row-grain: entity PK
        # Row is gone
        assert txn_service.list_notes(sample_transaction_id) == []

    @pytest.mark.unit
    def test_delete_note_missing_raises_lookup(
        self, txn_service: TransactionService
    ) -> None:
        with pytest.raises(LookupError):
            txn_service.delete_note("doesnotexist", actor="cli")

    @pytest.mark.unit
    def test_list_notes_returns_chronological(
        self, txn_service: TransactionService, sample_transaction_id: str
    ) -> None:
        n1 = txn_service.add_note(sample_transaction_id, "first", actor="cli")
        n2 = txn_service.add_note(sample_transaction_id, "second", actor="cli")
        notes = txn_service.list_notes(sample_transaction_id)
        assert [n.note_id for n in notes] == [n1.note_id, n2.note_id]
        assert [n.text for n in notes] == ["first", "second"]

    @pytest.mark.unit
    def test_list_notes_empty_for_unknown_transaction(
        self, txn_service: TransactionService
    ) -> None:
        assert txn_service.list_notes("nope") == []

    @pytest.mark.unit
    def test_lazy_audit_service_default(self, transaction_db: Database) -> None:
        # When constructed without an explicit audit service, one is built lazily
        # so all existing call sites continue to work.
        service = TransactionService(transaction_db)
        note = service.add_note("T1", "lazy default", actor="cli")
        assert note.text == "lazy default"


class TestTags:
    """Tests for TransactionService tag operations (Req 13–16)."""

    @pytest.fixture()
    def audit_service(self, transaction_db: Database) -> AuditService:
        return AuditService(transaction_db)

    @pytest.fixture()
    def txn_service(
        self, transaction_db: Database, audit_service: AuditService
    ) -> TransactionService:
        return TransactionService(transaction_db, audit=audit_service)

    @pytest.fixture()
    def sample_transaction_id(self) -> str:
        return "T1"

    @pytest.fixture()
    def txns_with_shared_tag(self, txn_service: TransactionService) -> list[str]:
        # T1, T2, T3 (three transactions all tagged "foo") for rename test.
        ids = ["T1", "T2", "T3"]
        for txn_id in ids:
            txn_service.add_tags(txn_id, ["foo"], actor="cli")
        return ids

    @pytest.mark.unit
    def test_add_tags_validates_pattern(
        self, txn_service: TransactionService, sample_transaction_id: str
    ) -> None:
        with pytest.raises(InvalidSlugError):
            txn_service.add_tags(sample_transaction_id, ["Bad Tag"], actor="cli")

    @pytest.mark.unit
    def test_add_tags_invalid_does_not_mutate(
        self,
        txn_service: TransactionService,
        sample_transaction_id: str,
    ) -> None:
        # 'foo' is valid, 'Bad Tag' is not — validation up front means no
        # partial state should land.
        with pytest.raises(InvalidSlugError):
            txn_service.add_tags(sample_transaction_id, ["foo", "Bad Tag"], actor="cli")
        assert txn_service.list_tags(sample_transaction_id) == []

    @pytest.mark.unit
    def test_add_tags_returns_only_added(
        self,
        txn_service: TransactionService,
        sample_transaction_id: str,
    ) -> None:
        added = txn_service.add_tags(sample_transaction_id, ["foo", "bar"], actor="cli")
        assert sorted(added) == ["bar", "foo"]
        # Re-add: foo already present, baz is new
        added2 = txn_service.add_tags(
            sample_transaction_id, ["foo", "baz"], actor="cli"
        )
        assert added2 == ["baz"]
        assert txn_service.list_tags(sample_transaction_id) == [
            "bar",
            "baz",
            "foo",
        ]

    @pytest.mark.unit
    def test_add_tags_idempotent_emits_no_audit_for_noop(
        self,
        txn_service: TransactionService,
        audit_service: AuditService,
        sample_transaction_id: str,
    ) -> None:
        added1 = txn_service.add_tags(sample_transaction_id, ["foo"], actor="cli")
        added2 = txn_service.add_tags(sample_transaction_id, ["foo"], actor="cli")
        assert added1 == ["foo"]
        assert added2 == []  # re-add is a no-op
        events = audit_service.list_events(action_pattern="tag.add")
        # Exactly one real tag.add; re-adding emits NO audit row (DN2).
        assert len(events) == 1
        assert events[0].before_value is None
        assert events[0].after_value is not None
        assert events[0].after_value["tag"] == "foo"

    @pytest.mark.unit
    def test_remove_tags_absent_emits_no_audit(
        self,
        txn_service: TransactionService,
        audit_service: AuditService,
        sample_transaction_id: str,
    ) -> None:
        removed = txn_service.remove_tags(
            sample_transaction_id, ["never-applied"], actor="cli"
        )
        assert removed == []
        # Removing an absent tag is a no-op and emits NO audit row (DN2).
        assert audit_service.list_events(action_pattern="tag.remove") == []

    @pytest.mark.unit
    def test_set_tags_diff_only_writes_delta(
        self,
        txn_service: TransactionService,
        audit_service: AuditService,
        sample_transaction_id: str,
    ) -> None:
        txn_service.set_tags(sample_transaction_id, ["foo", "bar"], actor="mcp")
        # Drop 'tag.add' events recorded by the first set_tags so we only see
        # the delta of the second call.
        first_add_count = len(audit_service.list_events(action_pattern="tag.add"))
        result = txn_service.set_tags(
            sample_transaction_id, ["bar", "baz"], actor="mcp"
        )
        assert result == ["bar", "baz"]
        assert txn_service.list_tags(sample_transaction_id) == ["bar", "baz"]

        adds = audit_service.list_events(action_pattern="tag.add")
        removes = audit_service.list_events(action_pattern="tag.remove")
        # foo and bar added in the first call, baz added in the second — third
        # add event since the start of the test.
        assert len(adds) == first_add_count + 1
        new_add = next(e for e in adds if (e.after_value or {}).get("tag") == "baz")
        assert new_add.before_value is None
        # foo removed (the one and only remove)
        assert len(removes) == 1
        assert (removes[0].before_value or {}).get("tag") == "foo"
        assert removes[0].context_json is None

    @pytest.mark.unit
    def test_set_tags_validates_before_mutating(
        self,
        txn_service: TransactionService,
        sample_transaction_id: str,
    ) -> None:
        txn_service.add_tags(sample_transaction_id, ["foo"], actor="mcp")
        with pytest.raises(InvalidSlugError):
            txn_service.set_tags(sample_transaction_id, ["bar", "Bad Tag"], actor="mcp")
        # Pre-existing state untouched
        assert txn_service.list_tags(sample_transaction_id) == ["foo"]

    @pytest.mark.unit
    def test_rename_tag_emits_parent_plus_per_row_children(
        self,
        txn_service: TransactionService,
        audit_service: AuditService,
        txns_with_shared_tag: list[str],
    ) -> None:
        result = txn_service.rename_tag("foo", "bar", actor="cli")
        assert isinstance(result, TagRenameResult)
        assert result.row_count == len(txns_with_shared_tag)

        chain = audit_service.chain_for(result.parent_audit_id)
        assert len(chain) == 1 + len(txns_with_shared_tag)
        children = [e for e in chain if e.audit_id != result.parent_audit_id]
        assert all(e.parent_audit_id == result.parent_audit_id for e in children)
        assert all(e.action == "tag.rename_row" for e in children)
        # Row-grain target_id: the renamed tag's composite PK (transaction_id:new_tag).
        assert {e.target_id for e in children} == {
            f"{txn}:bar" for txn in txns_with_shared_tag
        }

        parent = next(e for e in chain if e.audit_id == result.parent_audit_id)
        assert parent.action == "tag.rename"
        assert parent.target_id is None
        assert parent.before_value == {"old_tag": "foo"}
        assert parent.after_value == {
            "new_tag": "bar",
            "row_count": len(txns_with_shared_tag),
        }

        # All rows now carry the new tag, none the old.
        for txn_id in txns_with_shared_tag:
            assert "bar" in txn_service.list_tags(txn_id)
            assert "foo" not in txn_service.list_tags(txn_id)

    @pytest.mark.unit
    def test_granular_rename_preserves_no_row_parent_marker(
        self,
        txn_service: TransactionService,
        audit_service: AuditService,
    ) -> None:
        result = txn_service.rename_tag("missing", "new", actor="cli")

        assert result.row_count == 0
        assert result.parent_audit_id
        chain = audit_service.chain_for(result.parent_audit_id)
        assert len(chain) == 1
        assert chain[0].action == "tag.rename"
        assert chain[0].after_value == {"new_tag": "new", "row_count": 0}

    @pytest.mark.unit
    def test_list_distinct_tags_counts_applications(
        self, txn_service: TransactionService
    ) -> None:
        txn_service.add_tags("T1", ["foo", "bar"], actor="cli")
        txn_service.add_tags("T2", ["foo"], actor="cli")
        txn_service.add_tags("T3", ["foo"], actor="cli")
        assert txn_service.list_distinct_tags() == [("bar", 1), ("foo", 3)]

    @pytest.mark.unit
    def test_list_tags_empty_for_unknown_transaction(
        self, txn_service: TransactionService
    ) -> None:
        assert txn_service.list_tags("nope") == []


class TestSplits:
    """Tests for TransactionService split operations (Req 17–21)."""

    @pytest.fixture(autouse=True)
    def split_categories(self, transaction_db: Database) -> None:
        add_user_categories(
            transaction_db,
            *("Supplies", "Gas", "Misc", "Coffee", "Keep", "Legacy"),
            *("A", "B", "x", "y", "x" * CATEGORY_NAME_MAX_LEN),
            ("Legacy", "Adapter"),
        )

    @pytest.fixture()
    def audit_service(self, transaction_db: Database) -> AuditService:
        return AuditService(transaction_db)

    @pytest.fixture()
    def txn_service(
        self, transaction_db: Database, audit_service: AuditService
    ) -> TransactionService:
        return TransactionService(transaction_db, audit=audit_service)

    @pytest.fixture()
    def sample_transaction_id(self) -> str:
        # T1 from the transaction_db fixture (amount -50.00).
        return "T1"

    @pytest.fixture()
    def sample_transaction_id_amount_minus_100(self, transaction_db: Database) -> str:
        # Insert a parent transaction with amount=-100.00 for balance tests.
        transaction_db.conn.execute(
            """
            INSERT INTO core.fct_transactions (
                transaction_id, account_id, transaction_date, amount,
                amount_absolute, transaction_direction, description,
                transaction_type, is_pending, currency_code, source_type,
                source_extracted_at, loaded_at,
                transaction_year, transaction_month, transaction_day,
                transaction_day_of_week, transaction_year_month,
                transaction_year_quarter
            ) VALUES
            ('TSPLIT', 'A1', '2026-04-20', -100.00, 100.00, 'expense',
             'Big Box Store', 'DEBIT', false, 'USD', 'ofx',
             '2026-04-20', CURRENT_TIMESTAMP,
             2026, 4, 20, 6, '2026-04', '2026-Q2')
            """  # test input, not executing SQL
        )
        return "TSPLIT"

    @pytest.mark.unit
    def test_add_split_inserts_with_auto_incrementing_ord(
        self, txn_service: TransactionService, sample_transaction_id: str
    ) -> None:
        s1 = txn_service.add_split(
            sample_transaction_id,
            Decimal("-30.00"),
            category="Supplies",
            actor="cli",
        )
        s2 = txn_service.add_split(
            sample_transaction_id,
            Decimal("-20.00"),
            category="Gas",
            actor="cli",
        )
        s3 = txn_service.add_split(
            sample_transaction_id, Decimal("-10.00"), category="Misc", actor="cli"
        )
        assert isinstance(s1, Split)
        assert s1.ord == 0
        assert s2.ord == 1
        assert s3.ord == 2
        assert s1.amount == Decimal("-30.00")
        assert s1.split_id and len(s1.split_id) == 12

        splits = txn_service.list_splits(sample_transaction_id)
        assert [s.split_id for s in splits] == [s1.split_id, s2.split_id, s3.split_id]
        assert [s.ord for s in splits] == [0, 1, 2]

    @pytest.mark.unit
    def test_add_split_refuses_a_blank_category(
        self, txn_service: TransactionService, sample_transaction_id: str
    ) -> None:
        """A category of spaces is refused here as it already is over MCP.

        ``write_contracts._reject_whitespace_only`` refuses one on the typed
        path; ``add_split`` took it. Stored, it blocks the inheritance in
        ``core.fct_transaction_lines`` (``COALESCE(s.category, t.category)``
        reads ``'  '`` as present) and renders as a blank cell, so the split
        counts under no category while claiming to have one.
        """
        with pytest.raises(UserError, match="category must be non-empty") as exc:
            txn_service.add_split(
                sample_transaction_id, Decimal("-30.00"), category="   ", actor="cli"
            )
        assert exc.value.code == error_codes.TRANSACTION_INVALID_INPUT

    @pytest.mark.unit
    def test_add_split_refuses_a_blank_subcategory(
        self, txn_service: TransactionService, sample_transaction_id: str
    ) -> None:
        """The same rule on the other half of the pair `add_split` accepts.

        Named `subcategory`, since `--subcategory "   "` refused as "category"
        points the caller at the flag they got right.
        """
        with pytest.raises(UserError, match="subcategory must be non-empty"):
            txn_service.add_split(
                sample_transaction_id,
                Decimal("-30.00"),
                category="Gas",
                subcategory="   ",
                actor="cli",
            )

    @pytest.mark.unit
    def test_add_split_refuses_an_over_long_category(
        self, txn_service: TransactionService, sample_transaction_id: str
    ) -> None:
        """`add_split` had no length check at all before this PR."""
        with pytest.raises(
            UserError, match=f"category exceeds {CATEGORY_NAME_MAX_LEN} chars"
        ):
            txn_service.add_split(
                sample_transaction_id,
                Decimal("-30.00"),
                category="x" * (CATEGORY_NAME_MAX_LEN + 1),
                actor="cli",
            )

    @pytest.mark.unit
    def test_add_split_refuses_a_subcategory_without_a_category(
        self, txn_service: TransactionService, sample_transaction_id: str
    ) -> None:
        """The same hierarchy rule MCP's `SplitTarget` already enforces."""
        with pytest.raises(UserError, match="subcategory requires a category"):
            txn_service.add_split(
                sample_transaction_id,
                Decimal("-30.00"),
                subcategory="Coffee",
                actor="cli",
            )

    @pytest.mark.unit
    def test_add_split_keeps_a_category_at_the_limit(
        self, txn_service: TransactionService, sample_transaction_id: str
    ) -> None:
        """The boundary's other side, so `>` cannot silently become `>=`."""
        split = txn_service.add_split(
            sample_transaction_id,
            Decimal("-30.00"),
            category="x" * CATEGORY_NAME_MAX_LEN,
            actor="cli",
        )

        assert split.category == "x" * CATEGORY_NAME_MAX_LEN

    @pytest.mark.unit
    def test_add_split_keeps_a_category_a_person_wrote(
        self, txn_service: TransactionService, sample_transaction_id: str
    ) -> None:
        """The restraint half: only blank is refused."""
        split = txn_service.add_split(
            sample_transaction_id, Decimal("-30.00"), category="Gas", actor="cli"
        )

        assert split.category == "Gas"

    @pytest.mark.unit
    def test_add_split_emits_audit(
        self,
        txn_service: TransactionService,
        audit_service: AuditService,
        sample_transaction_id: str,
    ) -> None:
        s = txn_service.add_split(
            sample_transaction_id,
            Decimal("-25.50"),
            category="Coffee",
            actor="cli",
        )
        events = audit_service.list_events(
            action_pattern="split.add", target_id=s.split_id
        )
        assert len(events) == 1
        assert events[0].before_value is None
        # Full-row capture (DN1); amount serialized to str.
        after = events[0].after_value
        assert after is not None
        assert after["split_id"] == s.split_id
        assert after["amount"] == "-25.50"
        assert after["category"] == "Coffee"
        assert "created_at" in after
        assert events[0].target_table == "transaction_splits"
        assert events[0].target_schema == "app"

    @pytest.mark.unit
    def test_remove_split_emits_audit_with_before(
        self,
        txn_service: TransactionService,
        audit_service: AuditService,
        sample_transaction_id: str,
    ) -> None:
        s = txn_service.add_split(
            sample_transaction_id,
            Decimal("-10.00"),
            category="Coffee",
            actor="cli",
        )
        txn_service.remove_split(s.split_id, actor="cli")
        events = audit_service.list_events(action_pattern="split.remove")
        assert len(events) == 1
        assert events[0].after_value is None
        # Full prior row captured (DN1).
        before = events[0].before_value
        assert before is not None
        assert before["split_id"] == s.split_id
        assert before["amount"] == "-10.00"
        assert before["category"] == "Coffee"
        assert events[0].target_id == s.split_id  # row-grain: entity PK
        assert txn_service.list_splits(sample_transaction_id) == []

    @pytest.mark.unit
    def test_remove_split_missing_raises_lookup(
        self, txn_service: TransactionService
    ) -> None:
        with pytest.raises(LookupError):
            txn_service.remove_split("doesnotexist", actor="cli")

    @pytest.mark.unit
    def test_get_split_returns_matching_split(
        self, txn_service: TransactionService, sample_transaction_id: str
    ) -> None:
        added = txn_service.add_split(
            sample_transaction_id,
            Decimal("-15.00"),
            category="Coffee",
            actor="cli",
        )
        found = txn_service.get_split(added.split_id)
        assert found is not None
        assert found.split_id == added.split_id
        assert found.transaction_id == sample_transaction_id
        assert found.amount == Decimal("-15.00")
        assert found.category == "Coffee"

    @pytest.mark.unit
    def test_get_split_returns_none_when_missing(
        self, txn_service: TransactionService
    ) -> None:
        assert txn_service.get_split("doesnotexist") is None

    @pytest.mark.unit
    def test_clear_splits_removes_all_and_emits_per_row_remove(
        self,
        txn_service: TransactionService,
        audit_service: AuditService,
        sample_transaction_id: str,
    ) -> None:
        txn_service.add_split(
            sample_transaction_id, Decimal("-10.00"), category="A", actor="cli"
        )
        txn_service.add_split(
            sample_transaction_id, Decimal("-20.00"), category="B", actor="cli"
        )
        txn_service.clear_splits(sample_transaction_id, actor="cli")
        assert txn_service.list_splits(sample_transaction_id) == []
        # DN3: clear emits one split.remove per row (no split.clear summary),
        # so each cleared split stays individually undoable.
        assert audit_service.list_events(action_pattern="split.clear") == []
        # Row-grain: each split.remove targets its own split_id, so filter by action
        # (only this transaction has splits in the test).
        removes = audit_service.list_events(action_pattern="split.remove")
        assert len(removes) == 2
        amounts = {e.before_value["amount"] for e in removes if e.before_value}
        assert amounts == {"-10.00", "-20.00"}

    @pytest.mark.unit
    def test_clear_splits_noop_when_empty(
        self,
        txn_service: TransactionService,
        audit_service: AuditService,
        sample_transaction_id: str,
    ) -> None:
        txn_service.clear_splits(sample_transaction_id, actor="cli")
        # Nothing to clear → no audit rows at all (DN3: no split.clear, no rows).
        assert audit_service.list_events(action_pattern="split.remove") == []

    @pytest.mark.unit
    def test_set_splits_replaces_all_atomically(
        self,
        txn_service: TransactionService,
        sample_transaction_id: str,
    ) -> None:
        txn_service.add_split(
            sample_transaction_id, Decimal("-10.00"), category="A", actor="cli"
        )
        result = txn_service.set_splits(
            sample_transaction_id,
            [
                {
                    "amount": Decimal("-50.00"),
                    "category": "B",
                    "subcategory": None,
                    "note": None,
                }
            ],
            actor="mcp",
        )
        assert len(result) == 1
        assert result[0].amount == Decimal("-50.00")
        assert result[0].category == "B"
        assert result[0].ord == 0
        listed = txn_service.list_splits(sample_transaction_id)
        assert [(s.amount, s.category) for s in listed] == [(Decimal("-50.00"), "B")]

    @pytest.mark.unit
    def test_set_splits_validates_before_mutating(
        self,
        txn_service: TransactionService,
        sample_transaction_id: str,
    ) -> None:
        # Seed an existing split that should remain untouched on validation failure.
        txn_service.add_split(
            sample_transaction_id, Decimal("-10.00"), category="Keep", actor="cli"
        )
        with pytest.raises(UserError):
            txn_service.set_splits(
                sample_transaction_id,
                [
                    {"amount": Decimal("-5.00"), "category": "ok"},
                    {"amount": 7.0, "category": "bad-float"},  # not Decimal
                ],
                actor="mcp",
            )
        listed = txn_service.list_splits(sample_transaction_id)
        assert [(s.amount, s.category) for s in listed] == [(Decimal("-10.00"), "Keep")]

    @pytest.mark.unit
    def test_set_splits_preserves_legacy_adapter_inputs(
        self,
        txn_service: TransactionService,
        sample_transaction_id: str,
    ) -> None:
        """The untyped-dict arm quantizes amounts and ignores keys it invents.

        Both halves are the adapter's actual contract: a legacy caller may hand
        over more precision than the column holds, and may carry keys this
        service never had a field for. Neither is an error.

        This used to pass ``subcategory`` with no ``category`` to exercise the
        unknown-key half, which incidentally pinned an orphan as an accepted
        state. It is not one — ``resolve_category_id`` cannot resolve a lone
        subcategory to a ``category_id``, so the row would store a label the FK
        disagrees with. ``test_set_splits_refuses_a_subcategory_without_a_category``
        now covers the refusal; this test keeps only what it was named for.
        """
        result = txn_service.set_splits(
            sample_transaction_id,
            [
                {
                    "amount": Decimal("0.001"),
                    "category": "Legacy",
                    "subcategory": "Adapter",
                    "legacy_extra": "ignored",
                }
            ],
            actor="mcp",
        )

        assert len(result) == 1
        assert result[0].amount == Decimal("0.00")
        assert result[0].category == "Legacy"
        assert result[0].subcategory == "Adapter"

    @pytest.mark.unit
    def test_set_splits_reinserts_identical_state_with_new_ids_and_audits(
        self,
        txn_service: TransactionService,
        audit_service: AuditService,
        sample_transaction_id: str,
    ) -> None:
        target = [{"amount": Decimal("-50.00"), "category": "Legacy"}]
        first = txn_service.set_splits(sample_transaction_id, target, actor="mcp")
        add_count = len(audit_service.list_events(action_pattern="split.add"))
        remove_count = len(audit_service.list_events(action_pattern="split.remove"))

        second = txn_service.set_splits(sample_transaction_id, target, actor="mcp")

        assert second[0].split_id != first[0].split_id
        assert (
            len(audit_service.list_events(action_pattern="split.add")) == add_count + 1
        )
        assert (
            len(audit_service.list_events(action_pattern="split.remove"))
            == remove_count + 1
        )

    @pytest.mark.unit
    def test_splits_balance_returns_signed_residual(
        self,
        txn_service: TransactionService,
        sample_transaction_id_amount_minus_100: str,
    ) -> None:
        txn_service.add_split(
            sample_transaction_id_amount_minus_100,
            Decimal("-60.00"),
            category="A",
            actor="cli",
        )
        # parent -100, children -60 → residual = -100 - (-60) = -40
        residual = txn_service.splits_balance(sample_transaction_id_amount_minus_100)
        assert residual == Decimal("-40.00")
        assert isinstance(residual, Decimal)

    @pytest.mark.unit
    def test_splits_balance_zero_when_balanced(
        self,
        txn_service: TransactionService,
        sample_transaction_id_amount_minus_100: str,
    ) -> None:
        txn_service.add_split(
            sample_transaction_id_amount_minus_100,
            Decimal("-60.00"),
            category="A",
            actor="cli",
        )
        txn_service.add_split(
            sample_transaction_id_amount_minus_100,
            Decimal("-40.00"),
            category="B",
            actor="cli",
        )
        assert txn_service.splits_balance(
            sample_transaction_id_amount_minus_100
        ) == Decimal("0.00")

    @pytest.mark.unit
    def test_splits_balance_no_children_equals_parent(
        self,
        txn_service: TransactionService,
        sample_transaction_id_amount_minus_100: str,
    ) -> None:
        # No splits → residual = parent.amount
        assert txn_service.splits_balance(
            sample_transaction_id_amount_minus_100
        ) == Decimal("-100.00")

    @pytest.mark.unit
    def test_splits_balance_missing_parent_raises_lookup(
        self, txn_service: TransactionService
    ) -> None:
        with pytest.raises(LookupError):
            txn_service.splits_balance("nope")

    @pytest.mark.unit
    def test_list_splits_honors_ord(
        self, txn_service: TransactionService, sample_transaction_id: str
    ) -> None:
        s1 = txn_service.add_split(
            sample_transaction_id, Decimal("-1.00"), category="x", actor="cli"
        )
        s2 = txn_service.add_split(
            sample_transaction_id, Decimal("-2.00"), category="y", actor="cli"
        )
        splits = txn_service.list_splits(sample_transaction_id)
        assert [s.ord for s in splits] == [0, 1]
        assert [s.split_id for s in splits] == [s1.split_id, s2.split_id]

    @pytest.mark.unit
    def test_list_splits_empty_for_unknown_transaction(
        self, txn_service: TransactionService
    ) -> None:
        assert txn_service.list_splits("nope") == []


class TestSplitsDualWrite:
    """Phase 1 dual-write: split writers populate category_id from (category, subcategory)."""

    @pytest.fixture()
    def audit_service(self, transaction_db: Database) -> AuditService:
        return AuditService(transaction_db)

    @pytest.fixture()
    def txn_service(
        self, transaction_db: Database, audit_service: AuditService
    ) -> TransactionService:
        return TransactionService(transaction_db, audit=audit_service)

    @pytest.fixture()
    def sample_transaction_id(self) -> str:
        return "T1"

    @pytest.mark.unit
    def test_add_split_populates_category_id(
        self,
        txn_service: TransactionService,
        transaction_db: Database,
        sample_transaction_id: str,
    ) -> None:
        from moneybin.services.categorization import CategorizationService
        from tests.moneybin.db_helpers import seed_categories_view

        seed_categories_view(transaction_db)
        cat_id = CategorizationService(transaction_db).applier.create_category(
            "Hobbies"
        )
        split = txn_service.add_split(
            sample_transaction_id,
            Decimal("-15.00"),
            category="Hobbies",
            actor="cli",
        )
        row = transaction_db.conn.execute(
            "SELECT category_id FROM app.transaction_splits WHERE split_id = ?",
            [split.split_id],
        ).fetchone()
        assert row == (cat_id,)

    @pytest.mark.unit
    def test_add_split_without_category_leaves_fk_null(
        self,
        txn_service: TransactionService,
        transaction_db: Database,
        sample_transaction_id: str,
    ) -> None:
        split = txn_service.add_split(
            sample_transaction_id,
            Decimal("-7.50"),
            category=None,
            subcategory=None,
            note="cash back",
            actor="cli",
        )
        row = transaction_db.conn.execute(
            "SELECT category, category_id FROM app.transaction_splits "
            "WHERE split_id = ?",
            [split.split_id],
        ).fetchone()
        assert row == (None, None)

    @pytest.mark.unit
    def test_set_splits_populates_category_id_per_row(
        self,
        txn_service: TransactionService,
        transaction_db: Database,
        sample_transaction_id: str,
    ) -> None:
        from moneybin.services.categorization import CategorizationService
        from tests.moneybin.db_helpers import seed_categories_view

        seed_categories_view(transaction_db)
        cat_id = CategorizationService(transaction_db).applier.create_category(
            "Hobbies"
        )
        result = txn_service.set_splits(
            sample_transaction_id,
            [
                {
                    "amount": Decimal("-20.00"),
                    "category": "Hobbies",
                    "subcategory": None,
                    "note": None,
                },
                {
                    "amount": Decimal("-30.00"),
                    "category": None,
                    "subcategory": None,
                    "note": "uncategorized",
                },
            ],
            actor="mcp",
        )
        rows = transaction_db.conn.execute(
            "SELECT category, category_id FROM app.transaction_splits "
            "WHERE transaction_id = ? ORDER BY ord",
            [sample_transaction_id],
        ).fetchall()
        assert rows == [("Hobbies", cat_id), (None, None)]
        # `set_splits` returns Split rows in the same ord sequence; sanity-check.
        assert [s.category for s in result] == ["Hobbies", None]


class TestManualEntry:
    """Tests for ``TransactionService.create_manual_batch`` (Task 7a)."""

    @staticmethod
    def _seed_account(database: Database, account_id: str = "A1") -> None:
        database.conn.execute(
            "INSERT INTO core.dim_accounts (account_id) VALUES (?)",
            [account_id],
        )
        link_dim_accounts(database)

    @staticmethod
    def _entry(**overrides: object) -> dict[str, object]:
        base: dict[str, object] = {
            "account": "A1",
            "amount": Decimal("-12.34"),
            "transaction_date": "2026-04-15",
            "description": "Coffee Shop",
        }
        base.update(overrides)
        return base

    @pytest.mark.unit
    def test_create_manual_batch_writes_one_import_log_row(
        self, transaction_db: Database
    ) -> None:
        self._seed_account(transaction_db)
        service = TransactionService(transaction_db)
        result = service.create_manual_batch(
            [self._entry(), self._entry(amount=Decimal("99.00"))],
            actor="cli",
        )
        assert isinstance(result, ManualBatchResult)
        assert len(result.results) == 2
        assert all(
            isinstance(r, ManualEntryRawResult)
            and r.source_transaction_id.startswith("manual_")
            for r in result.results
        )

        log_rows = transaction_db.conn.execute(
            "SELECT source_type, format_name FROM app.import_log WHERE import_id = ?",
            [result.import_id],
        ).fetchall()
        assert log_rows == [("manual", "manual_entry")]

        manual_rows = transaction_db.conn.execute(
            "SELECT source_transaction_id, import_id "
            "FROM raw.manual_transactions WHERE import_id = ?",
            [result.import_id],
        ).fetchall()
        assert len(manual_rows) == 2
        assert {r[0] for r in manual_rows} == {
            r.source_transaction_id for r in result.results
        }
        assert {r[1] for r in manual_rows} == {result.import_id}

    @pytest.mark.unit
    def test_create_manual_batch_returns_persisted_amount_and_currency(
        self, transaction_db: Database
    ) -> None:
        self._seed_account(transaction_db)
        result = TransactionService(transaction_db).create_manual_batch(
            [self._entry(amount=Decimal("-12.567"), currency_code=None)], actor="cli"
        )

        returned = result.results[0]
        stored = transaction_db.conn.execute(
            "SELECT amount, currency_code FROM raw.manual_transactions WHERE source_transaction_id = ?",
            [returned.source_transaction_id],
        ).fetchone()
        assert stored is not None
        assert returned.amount == stored[0]
        assert returned.currency_code == stored[1]

    @pytest.mark.unit
    def test_create_manual_batch_finalizes_the_batch_on_the_success_path(
        self, transaction_db: Database
    ) -> None:
        """A committed manual batch must reach the terminal ``complete`` status.

        ``finalize_import`` was reachable only from the ``except`` branch, so a
        *successful* write left the batch at ``importing`` forever — which
        ``find_existing_import`` cannot distinguish from a genuinely crashed
        write, the exact distinction it exists to draw.
        """
        self._seed_account(transaction_db)
        service = TransactionService(transaction_db)
        result = service.create_manual_batch(
            [self._entry(), self._entry(amount=Decimal("99.00"))], actor="cli"
        )

        row = transaction_db.conn.execute(
            "SELECT status, rows_total, rows_imported, completed_at "
            "FROM app.import_log WHERE import_id = ?",
            [result.import_id],
        ).fetchone()
        assert row is not None
        status, rows_total, rows_imported, completed_at = row
        assert status == "complete"
        assert rows_total == 2
        assert rows_imported == 2
        assert completed_at is not None

    @pytest.mark.unit
    def test_create_manual_batch_emits_one_manual_create_audit(
        self, transaction_db: Database
    ) -> None:
        self._seed_account(transaction_db)
        service = TransactionService(transaction_db)
        result = service.create_manual_batch(
            [self._entry(), self._entry()], actor="cli"
        )

        audit_rows = transaction_db.conn.execute(
            "SELECT action, target_id, after_value FROM app.audit_log "
            "WHERE action = 'manual.create'"
        ).fetchall()
        assert len(audit_rows) == 1
        action, target_id, after_value = audit_rows[0]
        assert action == "manual.create"
        assert target_id == result.import_id
        import json as _json

        assert _json.loads(after_value) == {"row_count": 2}

    @pytest.mark.unit
    def test_create_manual_batch_rejects_whole_batch_on_validation_failure(
        self, transaction_db: Database
    ) -> None:
        self._seed_account(transaction_db)
        service = TransactionService(transaction_db)
        with pytest.raises(UserError, match="No account matches"):
            service.create_manual_batch(
                [
                    self._entry(),
                    self._entry(account="GHOST"),
                    self._entry(),
                ],
                actor="cli",
            )
        # No raw rows and no import_log row should have been written.
        manual_count = transaction_db.conn.execute(
            "SELECT COUNT(*) FROM raw.manual_transactions"
        ).fetchone()
        assert manual_count is not None
        assert manual_count[0] == 0
        log_count = transaction_db.conn.execute(
            "SELECT COUNT(*) FROM app.import_log WHERE source_type = 'manual'"
        ).fetchone()
        assert log_count is not None
        assert log_count[0] == 0

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("category", "subcategory", "field"),
        [
            (None, "Coffee", "subcategory"),
            # Names `category`, not `subcategory`: the blank category is now
            # refused on its own terms before the pair rule is reached, so the
            # message points at the field the caller actually got wrong.
            ("   ", "Coffee", "category"),
            ("Food", "   ", "subcategory"),
            ("x" * 101, None, "category"),
            ("Food", "x" * 101, "subcategory"),
        ],
    )
    def test_create_manual_batch_refuses_an_unusable_category_pair(
        self,
        transaction_db: Database,
        category: str | None,
        subcategory: str | None,
        field: str,
    ) -> None:
        """`transactions create` takes the same pair rules as a split.

        Each of these reached a write and reported success. The first two put
        a subcategory on a transaction with no category to hang it off: the
        ``cat_entries`` filter gates on ``category`` alone, so the entry was
        dropped whole and the subcategory vanished without a word. The third
        passed that filter and reached ``set_category_in_active_txn``, which
        validates nothing, storing the blank against a NULL ``category_id``.

        The last two are the length cap. Narrowing this check to preserve the
        blank-category skip is what dropped it: with ``validate_category_text``
        no longer reached for ``category``, an over-long one flowed to the
        write and landed in ``app.transaction_categories.category``, an
        unbounded ``VARCHAR`` with no CHECK, while ``add_split`` and
        ``create_merchant_core`` refused the identical string.

        A blank category with no subcategory is refused too, by
        ``test_create_manual_batch_refuses_blank_category_string``. It stores
        nothing wrong, so it was long treated as a harmless skip; what that
        cost was consistency, since ``splits add`` and ``create_merchant_core``
        refuse the identical string. ``None`` remains the way to say a
        transaction is uncategorized.
        """
        self._seed_account(transaction_db)
        service = TransactionService(transaction_db)
        with pytest.raises(UserError, match=rf"entries\[0\]\.{field}") as exc:
            service.create_manual_batch(
                [self._entry(category=category, subcategory=subcategory)],
                actor="cli",
            )
        assert exc.value.code == error_codes.TRANSACTION_INVALID_INPUT
        # Validation runs before any insert, so the batch leaves no trace.
        raw_count = transaction_db.conn.execute(
            "SELECT COUNT(*) FROM raw.manual_transactions"
        ).fetchone()
        assert raw_count is not None
        assert raw_count[0] == 0

    @pytest.mark.unit
    def test_create_manual_batch_rejects_size_zero(
        self, transaction_db: Database
    ) -> None:
        service = TransactionService(transaction_db)
        with pytest.raises(ValueError, match="batch size"):
            service.create_manual_batch([], actor="cli")

    @pytest.mark.unit
    def test_create_manual_batch_rejects_size_above_100(
        self, transaction_db: Database
    ) -> None:
        self._seed_account(transaction_db)
        service = TransactionService(transaction_db)
        oversize = [self._entry() for _ in range(101)]
        with pytest.raises(ValueError, match="batch size"):
            service.create_manual_batch(oversize, actor="cli")
        # Size check fires before any DB mutation.
        log_count = transaction_db.conn.execute(
            "SELECT COUNT(*) FROM app.import_log WHERE source_type = 'manual'"
        ).fetchone()
        assert log_count is not None
        assert log_count[0] == 0

    @pytest.mark.unit
    @pytest.mark.unit
    def test_create_manual_batch_with_category_writes_user_categorization(
        self, transaction_db: Database
    ) -> None:
        import hashlib

        self._seed_account(transaction_db)
        add_user_categories(transaction_db, ("Food & Drink", "Coffee Shops"))
        service = TransactionService(transaction_db)
        result = service.create_manual_batch(
            [self._entry(category="Food & Drink", subcategory="Coffee Shops")],
            actor="cli",
        )
        # Raw row's category column stays NULL (categorization lives in app.).
        raw_rows = transaction_db.conn.execute(
            "SELECT category, subcategory FROM raw.manual_transactions "
            "WHERE import_id = ?",
            [result.import_id],
        ).fetchall()
        assert raw_rows == [(None, None)]

        # ManualEntryRawResult exposes the predicted gold key, and it matches
        # the SQLMesh int_transactions__matched fallback hash.
        entry_result = result.results[0]
        expected_txn_id = hashlib.sha256(
            f"manual|user|A1|{entry_result.source_transaction_id}".encode()
        ).hexdigest()[:16]
        assert entry_result.transaction_id == expected_txn_id

        # User-category row keyed on the predicted gold transaction_id.
        cat_rows = transaction_db.conn.execute(
            "SELECT category, subcategory, categorized_by "
            "FROM app.transaction_categories WHERE transaction_id = ?",
            [entry_result.transaction_id],
        ).fetchall()
        assert cat_rows == [("Food & Drink", "Coffee Shops", "user")]

        # And a category.set audit event was emitted alongside manual.create.
        actions = [
            r[0]
            for r in transaction_db.conn.execute(
                "SELECT action FROM app.audit_log ORDER BY occurred_at"
            ).fetchall()
        ]
        assert "manual.create" in actions
        assert "category.set" in actions

    @pytest.mark.unit
    def test_create_manual_batch_categorization_skips_transaction_id_resolution(
        self, transaction_db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Categorizing a fresh manual batch must not resolve ids it just minted.

        Each entry's ``transaction_id`` is the predicted gold key this same
        call derived moments earlier (see ``ManualEntryRawResult``'s
        docstring) — it cannot possibly be aliased yet, so resolving it again
        per row would cost up to ``_MANUAL_BATCH_MAX`` individual
        catalog+liveness round trips for zero benefit.
        """
        self._seed_account(transaction_db)
        add_user_categories(
            transaction_db,
            "Food & Drink",
            "Shopping",
            ("Food & Drink", "Coffee Shops"),
        )
        service = TransactionService(transaction_db)

        real_execute = transaction_db.execute
        liveness_queries: list[str] = []

        def counting_execute(query: str, params: list[Any] | None = None) -> object:
            if (
                "manual_transactions" in query.lower()
                and "transaction_id in (" in query.lower()
            ):
                liveness_queries.append(query)
            return real_execute(query, params)

        monkeypatch.setattr(transaction_db, "execute", counting_execute)

        result = service.create_manual_batch(
            [
                self._entry(category="Food & Drink", subcategory="Coffee Shops"),
                self._entry(category="Shopping", amount=Decimal("-20.00")),
                self._entry(category="Food & Drink", amount=Decimal("-30.00")),
            ],
            actor="cli",
        )

        assert len(liveness_queries) == 0, (
            "Expected zero transaction-id resolution queries for freshly-"
            f"minted manual ids, got {len(liveness_queries)}"
        )
        placeholders = ", ".join("?" for _ in result.results)
        cat_count = transaction_db.conn.execute(
            "SELECT COUNT(*) FROM app.transaction_categories "  # noqa: S608  # test-built placeholders, not user input
            f"WHERE transaction_id IN ({placeholders})",
            [r.transaction_id for r in result.results],
        ).fetchone()
        assert cat_count == (3,)

    @pytest.mark.unit
    def test_create_manual_batch_without_category_writes_no_categorization(
        self, transaction_db: Database
    ) -> None:
        self._seed_account(transaction_db)
        service = TransactionService(transaction_db)
        result = service.create_manual_batch(
            [self._entry(), self._entry(amount=Decimal("9.99"))],
            actor="cli",
        )
        cat_count = transaction_db.conn.execute(
            "SELECT COUNT(*) FROM app.transaction_categories WHERE transaction_id IN (?, ?)",
            [r.transaction_id for r in result.results],
        ).fetchone()
        assert cat_count is not None and cat_count[0] == 0
        cat_set = transaction_db.conn.execute(
            "SELECT COUNT(*) FROM app.audit_log WHERE action = 'category.set'"
        ).fetchone()
        assert cat_set is not None and cat_set[0] == 0

    @pytest.mark.unit
    def test_create_manual_batch_refuses_blank_category_string(
        self, transaction_db: Database
    ) -> None:
        """The last surface that absorbed a blank category now reports it.

        Storing nothing wrong is not the same as behaving the same way: an
        identical blank is refused by ``splits add`` and ``merchants create``,
        so absorbing it here left one input with two answers depending on which
        command a user reached for. The whole batch is refused before any
        insert, so nothing lands half-written.
        """
        self._seed_account(transaction_db)
        service = TransactionService(transaction_db)
        with pytest.raises(UserError, match=r"entries\[0\]\.category") as exc:
            service.create_manual_batch([self._entry(category="   ")], actor="cli")
        assert exc.value.code == error_codes.TRANSACTION_INVALID_INPUT
        raw_count = transaction_db.conn.execute(
            "SELECT COUNT(*) FROM raw.manual_transactions"
        ).fetchone()
        assert raw_count is not None
        assert raw_count[0] == 0

    @pytest.mark.unit
    def test_create_manual_batch_still_accepts_an_absent_category(
        self, transaction_db: Database
    ) -> None:
        """Refusing a blank must not turn "no category" into an error.

        ``None`` is the legitimate way to say a transaction is uncategorized,
        and it stays a skip: the row is created and no categorization row is
        written for it.
        """
        self._seed_account(transaction_db)
        service = TransactionService(transaction_db)
        result = service.create_manual_batch([self._entry()], actor="cli")
        cat_count = transaction_db.conn.execute(
            "SELECT COUNT(*) FROM app.transaction_categories WHERE transaction_id = ?",
            [result.results[0].transaction_id],
        ).fetchone()
        assert cat_count is not None and cat_count[0] == 0

    @pytest.mark.unit
    def test_create_manual_batch_leaves_currency_null_when_unspecified(
        self, transaction_db: Database
    ) -> None:
        """No caller-supplied currency must land as raw NULL, never 'USD'.

        Requirement 2 (multi-currency.md): no arm may fabricate a currency
        for a transaction whose actual currency is unknown.
        """
        self._seed_account(transaction_db)
        service = TransactionService(transaction_db)
        result = service.create_manual_batch([self._entry()], actor="cli")
        row = transaction_db.conn.execute(
            "SELECT currency_code FROM raw.manual_transactions WHERE import_id = ?",
            [result.import_id],
        ).fetchone()
        assert row is not None
        assert row[0] is None, (
            "unspecified currency must stay NULL, never default to USD"
        )

    @pytest.mark.unit
    def test_create_manual_batch_passes_through_explicit_currency(
        self, transaction_db: Database
    ) -> None:
        """A caller-supplied non-USD currency must survive the write unchanged."""
        self._seed_account(transaction_db)
        service = TransactionService(transaction_db)
        result = service.create_manual_batch(
            [self._entry(currency_code="EUR")], actor="cli"
        )
        row = transaction_db.conn.execute(
            "SELECT currency_code FROM raw.manual_transactions WHERE import_id = ?",
            [result.import_id],
        ).fetchone()
        assert row is not None
        assert row[0] == "EUR"

    @pytest.mark.unit
    def test_create_manual_batch_rejects_malformed_currency(
        self, transaction_db: Database
    ) -> None:
        """A malformed currency_code must be refused, matching accounts_set's check.

        The error message keeps the entries[{idx}] prefix every other check in
        _validate_manual_entry uses, so a bad entry in a large batch is
        attributable without a manual search.
        """
        self._seed_account(transaction_db)
        service = TransactionService(transaction_db)
        with pytest.raises(ValueError, match=r"entries\[0\]\.currency_code"):
            service.create_manual_batch([self._entry(currency_code="usd")], actor="cli")


def _interrupt_after(
    monkeypatch: pytest.MonkeyPatch, target: object, name: str, *, calls: int
) -> None:
    """Let ``target.name`` finish ``calls`` times, then raise as Ctrl-C would."""
    original = getattr(target, name)
    seen = 0

    def wrapper(*args: Any, **kwargs: Any) -> Any:
        nonlocal seen
        result = original(*args, **kwargs)
        seen += 1
        if seen == calls:
            raise KeyboardInterrupt
        return result

    monkeypatch.setattr(target, name, wrapper)


class TestInterruptedWrites:
    """Ctrl-C part-way through a write undoes it and leaves the database usable."""

    @pytest.fixture()
    def service(self, transaction_db: Database) -> TransactionService:
        add_user_categories(transaction_db, "Supplies")
        return TransactionService(transaction_db)

    @pytest.mark.unit
    def test_add_tags(
        self, service: TransactionService, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        with monkeypatch.context() as patch:
            _interrupt_after(patch, service._tags_repo, "add", calls=1)  # pyright: ignore[reportPrivateUsage]
            with pytest.raises(KeyboardInterrupt):
                service.add_tags("T1", ["one", "two"], actor="cli")
        assert service.list_tags("T1") == []
        assert service.add_tags("T1", ["one", "two"], actor="cli") == ["one", "two"]

    @pytest.mark.unit
    def test_remove_tags(
        self, service: TransactionService, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        service.add_tags("T1", ["one", "two"], actor="cli")
        with monkeypatch.context() as patch:
            _interrupt_after(patch, service._tags_repo, "remove", calls=1)  # pyright: ignore[reportPrivateUsage]
            with pytest.raises(KeyboardInterrupt):
                service.remove_tags("T1", ["one", "two"], actor="cli")
        assert service.list_tags("T1") == ["one", "two"]
        assert service.remove_tags("T1", ["one", "two"], actor="cli") == ["one", "two"]

    @pytest.mark.unit
    def test_add_split(
        self, service: TransactionService, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def add() -> Split:
            return service.add_split(
                "T1", Decimal("-30.00"), category="Supplies", actor="cli"
            )

        with monkeypatch.context() as patch:
            _interrupt_after(patch, service._splits_repo, "insert", calls=1)  # pyright: ignore[reportPrivateUsage]
            with pytest.raises(KeyboardInterrupt):
                add()
        assert service.list_splits("T1") == []
        assert add().ord == 0

    @pytest.mark.unit
    def test_manual_batch_is_undone_and_marked_failed(
        self,
        service: TransactionService,
        transaction_db: Database,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        TestManualEntry._seed_account(transaction_db)  # pyright: ignore[reportPrivateUsage]
        _interrupt_after(
            monkeypatch,
            service._audit,  # pyright: ignore[reportPrivateUsage]
            "record_audit_event",
            calls=1,
        )
        with pytest.raises(KeyboardInterrupt):
            service.create_manual_batch(
                [TestManualEntry._entry()],  # pyright: ignore[reportPrivateUsage]
                actor="cli",
            )
        assert transaction_db.conn.execute(
            "SELECT COUNT(*) FROM raw.manual_transactions"
        ).fetchone() == (0,)
        assert transaction_db.conn.execute(
            "SELECT status FROM app.import_log"
        ).fetchall() == [("failed",)]

    @pytest.mark.unit
    def test_manual_batch_keeps_the_original_error_when_marking_it_failed_breaks(
        self,
        service: TransactionService,
        transaction_db: Database,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        TestManualEntry._seed_account(transaction_db)  # pyright: ignore[reportPrivateUsage]
        mark_failed = MagicMock(side_effect=RuntimeError("log write broke on -1357.90"))
        monkeypatch.setattr(ImportLogRepo, "finalize_import", mark_failed)
        monkeypatch.setattr(
            service._audit,  # pyright: ignore[reportPrivateUsage]
            "record_audit_event",
            MagicMock(side_effect=ValueError("entry broke")),
        )

        with pytest.raises(ValueError, match="^entry broke$"):
            service.create_manual_batch(
                [TestManualEntry._entry()],  # pyright: ignore[reportPrivateUsage]
                actor="cli",
            )

        mark_failed.assert_called_once()
        assert "finalize_import(failed) raised for import_id=" in caplog.text
        assert "-1357.90" not in caplog.text

    @pytest.mark.unit
    def test_manual_batch_categories_are_all_or_nothing(
        self,
        service: TransactionService,
        transaction_db: Database,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        TestManualEntry._seed_account(transaction_db)  # pyright: ignore[reportPrivateUsage]
        _interrupt_after(
            monkeypatch,
            MatchApplier,
            "set_category_in_active_txn",
            calls=1,
        )
        count_categories = "SELECT COUNT(*) FROM app.transaction_categories"
        before = transaction_db.conn.execute(count_categories).fetchone()
        entry = TestManualEntry._entry(category="Supplies")  # pyright: ignore[reportPrivateUsage]
        with pytest.raises(KeyboardInterrupt):
            service.create_manual_batch([entry, entry], actor="cli")
        # The entries were already saved; only their categories are undone.
        assert transaction_db.conn.execute(
            "SELECT COUNT(*) FROM raw.manual_transactions"
        ).fetchone() == (2,)
        assert transaction_db.conn.execute(count_categories).fetchone() == before
        # A new transaction can start, so none was left open.
        transaction_db.begin()
        transaction_db.rollback()


class TestCurationTransactionIdResolution:
    """Curation writes resolve a superseded transaction_id (issue #538).

    ``transaction_db`` seeds ``core.fct_transactions`` (and, via the class
    override below, ``prep.int_transactions__matched``) with a live 'T1'; each
    test additionally aliases 'T1_OLD' -> 'T1' in ``app.transaction_id_aliases``
    to model a dedup merge that re-keyed the canonical id after a caller had
    already been handed the old one.
    """

    @pytest.fixture()
    def transaction_db(self, transaction_db: Database) -> Database:
        """The module fixture, with the liveness oracle seeded from the fact."""
        _mirror_fct_ids_into_matched(transaction_db)
        return transaction_db

    @pytest.fixture()
    def superseded_db(self, transaction_db: Database) -> Database:
        transaction_db.conn.execute(
            "INSERT INTO app.transaction_id_aliases "
            "(old_transaction_id, new_transaction_id, created_at) "
            "VALUES ('T1_OLD', 'T1', CURRENT_TIMESTAMP)"
        )
        return transaction_db

    @staticmethod
    def _reachable_via_fct(
        db: Database, *, table: str, id_column: str, id_value: str
    ) -> bool:
        """Whether a curation row is reachable by the doctor's own anti-join.

        Same shape as the FK invariants: ``core.fct_transactions`` joined on
        ``transaction_id``.
        """
        row = db.conn.execute(
            f"SELECT 1 FROM {table} c "  # noqa: S608  # test-only table name from a fixed allowlist
            "JOIN core.fct_transactions t ON t.transaction_id = c.transaction_id "
            f"WHERE c.{id_column} = ?",
            [id_value],
        ).fetchone()
        return row is not None

    @pytest.mark.unit
    def test_add_note_against_superseded_id_resolves_to_live_transaction(
        self, superseded_db: Database
    ) -> None:
        service = TransactionService(superseded_db)
        note = service.add_note("T1_OLD", "resolved note", actor="test")
        assert note.transaction_id == "T1"
        assert self._reachable_via_fct(
            superseded_db,
            table="app.transaction_notes",
            id_column="note_id",
            id_value=note.note_id,
        )

    @pytest.mark.unit
    def test_add_tags_against_superseded_id_resolves_to_live_transaction(
        self, superseded_db: Database
    ) -> None:
        service = TransactionService(superseded_db)
        added = service.add_tags("T1_OLD", ["roadtrip"], actor="test")
        assert added == ["roadtrip"]
        assert service.list_tags("T1") == ["roadtrip"]
        assert service.list_tags("T1_OLD") == []

    @pytest.mark.unit
    def test_add_split_against_superseded_id_resolves_to_live_transaction(
        self, superseded_db: Database
    ) -> None:
        service = TransactionService(superseded_db)
        split = service.add_split(
            "T1_OLD", Decimal("-50.00"), note="half", actor="test"
        )
        assert split.transaction_id == "T1"
        assert self._reachable_via_fct(
            superseded_db,
            table="app.transaction_splits",
            id_column="split_id",
            id_value=split.split_id,
        )

    @pytest.mark.unit
    def test_remove_tags_against_superseded_id_resolves_to_live_transaction(
        self, superseded_db: Database
    ) -> None:
        service = TransactionService(superseded_db)
        service.add_tags("T1", ["roadtrip"], actor="test")
        removed = service.remove_tags("T1_OLD", ["roadtrip"], actor="test")
        assert removed == ["roadtrip"]
        assert service.list_tags("T1") == []

    @pytest.mark.unit
    def test_set_tags_against_superseded_id_resolves_to_live_transaction(
        self, superseded_db: Database
    ) -> None:
        service = TransactionService(superseded_db)
        result = service.set_tags("T1_OLD", ["roadtrip"], actor="test")
        assert result == ["roadtrip"]
        assert service.list_tags("T1") == ["roadtrip"]

    @pytest.mark.unit
    def test_clear_splits_against_superseded_id_resolves_to_live_transaction(
        self, superseded_db: Database
    ) -> None:
        service = TransactionService(superseded_db)
        service.add_split("T1", Decimal("-50.00"), note="half", actor="test")
        service.clear_splits("T1_OLD", actor="test")
        assert service.list_splits("T1") == []

    @pytest.mark.unit
    def test_set_splits_against_superseded_id_resolves_to_live_transaction(
        self, superseded_db: Database
    ) -> None:
        service = TransactionService(superseded_db)
        result = service.set_splits(
            "T1_OLD", [{"amount": Decimal("-50.00")}], actor="test"
        )
        assert [split.transaction_id for split in result] == ["T1"]
        assert [split.transaction_id for split in service.list_splits("T1")] == ["T1"]

    @pytest.mark.unit
    def test_add_note_against_unresolvable_id_raises_user_error(
        self, transaction_db: Database
    ) -> None:
        """An unresolvable id is refused, never silently written as an orphan.

        No ``core.fct_transactions`` row, no alias — issue #538 acceptance
        criterion 2.
        """
        service = TransactionService(transaction_db)
        with pytest.raises(UserError, match="transaction reference") as exc_info:
            service.add_note("NEVER_EXISTED", "x", actor="test")
        assert exc_info.value.code == error_codes.TRANSACTION_REFERENCE_NOT_FOUND
        assert service.list_notes("NEVER_EXISTED") == []
        orphan_count = transaction_db.conn.execute(
            "SELECT COUNT(*) FROM app.transaction_notes"
        ).fetchone()
        assert orphan_count == (0,)

    @pytest.mark.unit
    def test_remove_tags_against_unresolvable_id_stays_a_noop(
        self, transaction_db: Database
    ) -> None:
        """A pure removal never refuses for liveness (add-vs-remove asymmetry).

        ``remove_tags`` only deletes state, so it must stay the idempotent
        no-op (DN2) it always was — refusing here would block the exact
        orphan cleanup this id shape exists for: curation stranded on an id
        no healing pass can reach (see ``resolve_curation_transaction_id``'s
        ``required=False`` docstring).
        """
        service = TransactionService(transaction_db)
        removed = service.remove_tags("NEVER_EXISTED", ["roadtrip"], actor="test")
        assert removed == []

    @pytest.mark.unit
    def test_clear_splits_against_unresolvable_id_stays_a_noop(
        self, transaction_db: Database
    ) -> None:
        """A pure removal never refuses for liveness (add-vs-remove asymmetry).

        ``clear_splits`` only deletes state, so an unknown id stays the
        idempotent no-op (DN2) it always was.
        """
        service = TransactionService(transaction_db)
        service.clear_splits("NEVER_EXISTED", actor="test")  # must not raise

    @pytest.mark.unit
    def test_set_tags_against_unresolvable_id_raises_user_error(
        self, transaction_db: Database
    ) -> None:
        """A non-empty ``set_tags`` can add state, so it still refuses.

        Distinguishes ``set_tags`` from ``remove_tags``: the same granular
        writer resolves strictly when the desired list is non-empty (it can
        create a row) and permissively when it is empty (a pure clear) — see
        the sibling clear test below.
        """
        service = TransactionService(transaction_db)
        with pytest.raises(UserError, match="transaction reference") as exc_info:
            service.set_tags("NEVER_EXISTED", ["roadtrip"], actor="test")
        assert exc_info.value.code == error_codes.TRANSACTION_REFERENCE_NOT_FOUND

    @pytest.mark.unit
    def test_set_tags_clear_against_unresolvable_id_stays_a_noop(
        self, transaction_db: Database
    ) -> None:
        """``set_tags`` with an empty desired list is a pure clear — permissive."""
        service = TransactionService(transaction_db)
        result = service.set_tags("NEVER_EXISTED", [], actor="test")
        assert result == []

    @pytest.mark.unit
    def test_set_splits_against_unresolvable_id_raises_user_error(
        self, transaction_db: Database
    ) -> None:
        """A non-empty ``set_splits`` can add state, so it still refuses."""
        service = TransactionService(transaction_db)
        with pytest.raises(UserError, match="transaction reference") as exc_info:
            service.set_splits(
                "NEVER_EXISTED", [{"amount": Decimal("-50.00")}], actor="test"
            )
        assert exc_info.value.code == error_codes.TRANSACTION_REFERENCE_NOT_FOUND

    @pytest.mark.unit
    def test_set_splits_clear_against_unresolvable_id_stays_a_noop(
        self, transaction_db: Database
    ) -> None:
        """``set_splits`` with an empty desired list is a pure clear — permissive."""
        service = TransactionService(transaction_db)
        result = service.set_splits("NEVER_EXISTED", [], actor="test")
        assert result == []

    # -- apply_annotations (transactions_annotate) shares the same seam ------
    #
    # Coverage that the coarse batch pipeline behind the `transactions_annotate`
    # MCP tool resolves a superseded id exactly like the granular writers above
    # — the seam previously covered only add_note/add_tags/add_split/category writes
    # via their own direct methods, leaving the batch path unresolved.

    @pytest.mark.unit
    def test_apply_annotations_note_add_against_superseded_id_resolves_to_live(
        self, superseded_db: Database
    ) -> None:
        service = TransactionService(superseded_db)
        result = service.apply_annotations(
            [NoteAdd(kind="note_add", transaction_id="T1_OLD", text="resolved")],
            actor="mcp",
            operation_id="op_note_superseded",
        )
        notes = service.list_notes("T1")
        assert [note.text for note in notes] == ["resolved"]
        assert result.outcomes[0].target_ids == (notes[0].note_id,)
        assert service.list_notes("T1_OLD") == []

    @pytest.mark.unit
    def test_apply_annotations_tags_set_against_superseded_id_resolves_to_live(
        self, superseded_db: Database
    ) -> None:
        service = TransactionService(superseded_db)
        service.apply_annotations(
            [TagsSet(kind="tags_set", transaction_id="T1_OLD", tags=["roadtrip"])],
            actor="mcp",
            operation_id="op_tags_superseded",
        )
        assert service.list_tags("T1") == ["roadtrip"]
        assert service.list_tags("T1_OLD") == []

    @pytest.mark.unit
    def test_apply_annotations_splits_set_against_superseded_id_resolves_to_live(
        self, superseded_db: Database
    ) -> None:
        service = TransactionService(superseded_db)
        service.add_split("T1", Decimal("-50.00"), actor="test")
        service.apply_annotations(
            [SplitsSet(kind="splits_set", transaction_id="T1_OLD", splits=[])],
            actor="mcp",
            operation_id="op_splits_superseded",
        )
        assert service.list_splits("T1") == []

    @pytest.mark.unit
    def test_apply_annotations_binding_names_the_resolved_id(
        self, superseded_db: Database
    ) -> None:
        """The confirmation binding names the live id, never the caller's dead one.

        A superseded id is visible in no view, so binding a confirmation on it
        (instead of the live transaction the write will actually land on)
        would confirm a target the reader cannot look up.
        """
        service = TransactionService(superseded_db)
        plan = service.preview_annotations([
            NoteAdd(kind="note_add", transaction_id="T1_OLD", text="x")
        ])
        assert plan.items[0].target_ids == ("T1",)

    @pytest.mark.unit
    def test_apply_annotations_tags_set_permissive_clear_skips_amount_lookup(
        self, transaction_db: Database
    ) -> None:
        """TagsSet(tags=[]) on a fully-dead id with nothing to remove stays a no-op.

        Even paired in a batch with another item that does change state.
        Before this fix, ``_prepare_annotation``'s ``TagsSet`` branch called
        ``_annotation_transaction_amount`` whenever ``request.tags`` OR
        nothing was left to remove — so a fully-dead id with no existing
        tags (both empty) still hit the amount lookup and raised
        ``transaction_reference_not_found``, aborting the whole batch
        including the unrelated ``NoteAdd``. Mirrors the ``SplitsSet``
        branch, which already skips the lookup entirely when
        ``request.splits`` is empty.
        """
        service = TransactionService(transaction_db)

        result = service.apply_annotations(
            [
                NoteAdd(kind="note_add", transaction_id="T1", text="trip"),
                TagsSet(kind="tags_set", transaction_id="NEVER_EXISTED", tags=[]),
            ],
            actor="mcp",
            operation_id="op_dead_tags_clear_noop",
        )

        assert [outcome.changed for outcome in result.outcomes] == [True, False]
        assert service.list_notes("T1")[0].text == "trip"

    @pytest.mark.unit
    def test_apply_annotations_rejects_splits_set_collision_across_alias(
        self, superseded_db: Database
    ) -> None:
        """Two SplitsSet clears resolving to one live transaction must collide.

        Different raw ids must collide, not silently apply in sequence.
        ``SplitsSet`` has no secondary resolved-id check like ``TagsSet``'s
        ``_PreparedTagsSet`` branch, so it depends entirely on
        ``_reject_composed_annotations`` keying its overlap check on the
        RESOLVED id rather than the caller's raw ``transaction_id`` — 'T1_OLD'
        and 'T1' name the same live transaction via the alias.
        """
        service = TransactionService(superseded_db)
        service.add_split("T1", Decimal("-50.00"), actor="test")

        with pytest.raises(UserError) as exc:
            service.apply_annotations(
                [
                    SplitsSet(kind="splits_set", transaction_id="T1_OLD", splits=[]),
                    SplitsSet(kind="splits_set", transaction_id="T1", splits=[]),
                ],
                actor="mcp",
                operation_id="op_splits_alias_collision",
            )

        assert exc.value.code == "mutation_invalid_input"
        assert len(service.list_splits("T1")) == 1

    @pytest.mark.unit
    def test_apply_annotations_note_add_against_a_freshly_created_manual_id(
        self, transaction_db: Database
    ) -> None:
        """A note added moments after ``transactions_create`` must not be refused.

        Before the next ``refresh_run`` materializes the manual row into
        ``core.fct_transactions``, ``resolve_curation_transaction_id`` already
        treats the un-aliased manual row as live -- but the amount lookup
        right after it used to query ``core.fct_transactions`` only, so it
        disagreed with the resolver that just accepted the same id and
        refused. The granular ``add_note`` writer never hit this (it never
        needs the amount), so the coarse ``transactions_annotate`` path must
        match it rather than carry its own, stricter definition of liveness.
        """
        transaction_db.conn.execute(
            "INSERT INTO core.dim_accounts (account_id) VALUES ('A1')"
        )
        link_dim_accounts(transaction_db)
        service = TransactionService(transaction_db)
        batch = service.create_manual_batch(
            [
                {
                    "account": "A1",
                    "amount": Decimal("-12.34"),
                    "transaction_date": "2026-04-15",
                    "description": "Coffee Shop",
                }
            ],
            actor="cli",
        )
        manual_id = batch.results[0].transaction_id
        assert transaction_db.conn.execute(
            "SELECT COUNT(*) FROM core.fct_transactions WHERE transaction_id = ?",
            [manual_id],
        ).fetchone() == (0,), "not yet materialized -- the case under test"

        result = service.apply_annotations(
            [NoteAdd(kind="note_add", transaction_id=manual_id, text="pending review")],
            actor="mcp",
            operation_id="op_manual_note",
        )

        assert result.outcomes[0].changed is True
        assert [note.text for note in service.list_notes(manual_id)] == [
            "pending review"
        ]

    @pytest.mark.unit
    def test_preview_annotations_bulk_resolves_transaction_ids_once_per_batch(
        self, transaction_db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A batch of many NoteAdd requests must cost one bulk liveness query.

        Before this fix, ``_prepare_annotation`` called the single-id resolver
        once per transaction-addressed request, so a full batch (``requests``
        capped at ``settings.mcp.max_items``) cost up to N catalog+liveness
        round trips — doubled again by the MCP commit path re-running preflight
        before it writes. ``resolve_curation_transaction_ids`` collapses that
        into one chunked query per preview pass.
        """
        service = TransactionService(transaction_db)

        real_execute = transaction_db.execute
        liveness_queries: list[str] = []

        def counting_execute(query: str, params: list[Any] | None = None) -> object:
            if (
                "manual_transactions" in query.lower()
                and "transaction_id in (" in query.lower()
            ):
                liveness_queries.append(query)
            return real_execute(query, params)

        monkeypatch.setattr(transaction_db, "execute", counting_execute)

        requests = [
            NoteAdd(kind="note_add", transaction_id="T1", text=f"note {i}")
            for i in range(5)
        ]
        plan = service.preview_annotations(requests)

        assert len(plan.items) == 5
        assert len(liveness_queries) == 1, (
            f"Expected exactly 1 bulk liveness query for 5 requests in one "
            f"batch, got {len(liveness_queries)}"
        )


class TestUnknownCategoryRefused:
    """A category a person names must exist (MB-316).

    Stored as text with no id, a typo ranks as the user's own choice: it never
    reads as uncategorized and nothing automatic may replace it.
    """

    @pytest.fixture()
    def groceries_id(self, transaction_db: Database) -> str:
        transaction_db.conn.execute(
            "INSERT INTO core.dim_accounts (account_id) VALUES ('A1')"
        )
        link_dim_accounts(transaction_db)
        categories = CategorizationService(transaction_db)
        categories.applier.create_category("Food & Drink")
        return categories.applier.create_category(
            "Food & Drink", subcategory="Groceries"
        )

    @staticmethod
    def _entry(**fields: object) -> dict[str, object]:
        return {
            "account": "A1",
            "amount": Decimal("-5.00"),
            "transaction_date": "2026-04-01",
            "description": "Corner shop",
            **fields,
        }

    @staticmethod
    def _count(db: Database, table: str) -> int:
        row = db.conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()  # noqa: S608  # test-owned table name
        assert row is not None
        return int(row[0])

    @pytest.mark.unit
    def test_manual_entry_refuses_and_writes_nothing(
        self, transaction_db: Database, groceries_id: str
    ) -> None:
        before = self._count(transaction_db, "app.transaction_categories")
        with pytest.raises(UserError) as exc:
            TransactionService(transaction_db).create_manual_batch(
                [self._entry(), self._entry(category="Grocries")], actor="cli"
            )

        error = exc.value
        assert error.code == error_codes.TAXONOMY_CATEGORY_REFERENCE_NOT_FOUND
        assert error.message.startswith("entries[1].category matches no category")
        assert "Food & Drink / Groceries" in error.message
        # Typed text is unvetted, so it stays out of the logged message.
        assert "Grocries" not in error.message
        assert "Grocries" in (error.hint or "")
        assert error.details == {
            "close_matches": [{"category": "Food & Drink", "subcategory": "Groceries"}]
        }
        assert self._count(transaction_db, "raw.manual_transactions") == 0
        assert self._count(transaction_db, "app.import_log") == 0
        assert self._count(transaction_db, "app.transaction_categories") == before

    @pytest.mark.unit
    def test_manual_entry_stores_the_category_id(
        self, transaction_db: Database, groceries_id: str
    ) -> None:
        result = TransactionService(transaction_db).create_manual_batch(
            [self._entry(category="Food & Drink", subcategory="Groceries")],
            actor="cli",
        )
        assert transaction_db.conn.execute(
            "SELECT category_id FROM app.transaction_categories "
            "WHERE transaction_id = ?",
            [result.results[0].transaction_id],
        ).fetchone() == (groceries_id,)

    @pytest.mark.unit
    def test_a_name_unlike_any_category_lists_no_matches(
        self, transaction_db: Database, groceries_id: str
    ) -> None:
        with pytest.raises(UserError) as exc:
            TransactionService(transaction_db).create_manual_batch(
                [self._entry(category="zzzz")], actor="cli"
            )
        assert exc.value.message == "entries[0].category matches no category."
        assert exc.value.details == {"close_matches": []}

    @pytest.mark.unit
    def test_a_parent_with_no_row_of_its_own_suggests_its_children(
        self, transaction_db: Database, groceries_id: str
    ) -> None:
        CategorizationService(transaction_db).applier.create_category(
            "Hobbies", subcategory="Chess"
        )
        with pytest.raises(UserError, match="Hobbies / Chess"):
            TransactionService(transaction_db).add_split(
                "T1", Decimal("-5"), category="Hobbies", actor="cli"
            )

    @pytest.mark.unit
    def test_an_inactive_category_is_refused(
        self, transaction_db: Database, groceries_id: str
    ) -> None:
        CategorizationService(transaction_db).applier.toggle_category(
            groceries_id, is_active=False
        )
        with pytest.raises(UserError, match="inactive category") as exc:
            TransactionService(transaction_db).create_manual_batch(
                [self._entry(category="Food & Drink", subcategory="Groceries")],
                actor="cli",
            )
        assert exc.value.code == error_codes.TAXONOMY_CATEGORY_REFERENCE_NOT_FOUND

    @pytest.mark.unit
    @pytest.mark.parametrize("duplicate_active", [True, False])
    def test_duplicate_names(
        self, transaction_db: Database, groceries_id: str, duplicate_active: bool
    ) -> None:
        """Two active rows are ambiguous; an inactive twin is never chosen."""
        transaction_db.conn.execute(
            "INSERT INTO app.user_categories "
            "(category_id, category, subcategory, is_active) "
            "VALUES ('000000000000', 'Food & Drink', 'Groceries', ?)",
            [duplicate_active],
        )
        service = TransactionService(transaction_db)
        entry = self._entry(category="Food & Drink", subcategory="Groceries")
        if duplicate_active:
            with pytest.raises(UserError, match="more than one category") as exc:
                service.create_manual_batch([entry], actor="cli")
            assert exc.value.code == error_codes.MUTATION_AMBIGUOUS
            assert exc.value.details == {
                "candidate_ids": sorted(["000000000000", groceries_id])
            }
            return
        result = service.create_manual_batch([entry], actor="cli")
        assert transaction_db.conn.execute(
            "SELECT category_id FROM app.transaction_categories "
            "WHERE transaction_id = ?",
            [result.results[0].transaction_id],
        ).fetchone() == (groceries_id,)

    @pytest.mark.unit
    def test_add_split_refuses_and_writes_nothing(
        self, transaction_db: Database, groceries_id: str
    ) -> None:
        with pytest.raises(UserError, match="Food & Drink / Groceries") as exc:
            TransactionService(transaction_db).add_split(
                "T1", Decimal("-5"), category="Grocries", actor="cli"
            )
        assert exc.value.code == error_codes.TAXONOMY_CATEGORY_REFERENCE_NOT_FOUND
        assert self._count(transaction_db, "app.transaction_splits") == 0

    @pytest.mark.unit
    def test_set_splits_refuses_and_keeps_the_existing_splits(
        self, transaction_db: Database, groceries_id: str
    ) -> None:
        service = TransactionService(transaction_db)
        service.add_split("T1", Decimal("-5"), actor="cli")
        with pytest.raises(UserError, match=r"splits\[1\]\.category matches no"):
            service.set_splits(
                "T1",
                [
                    {"amount": Decimal("-1"), "category": "Food & Drink"},
                    {"amount": Decimal("-2"), "category": "Grocries"},
                ],
                actor="cli",
            )
        assert [s.amount for s in service.list_splits("T1")] == [Decimal("-5.00")]
