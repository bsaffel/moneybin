"""Tests for transactions_* MCP tools."""

from __future__ import annotations

from decimal import Decimal

import pytest
from fastmcp import FastMCP

from moneybin.database import Database, get_database
from moneybin.mcp.tools.transactions import (
    register_transaction_coarse_writes,
    register_transactions_tools,
    transactions_annotate_coarse,
)
from moneybin.protocol.write_contracts import (
    NoteAdd,
    NoteDelete,
    NoteEdit,
    SplitsSet,
    SplitTarget,
    TagRename,
    TagsSet,
)
from moneybin.services.transaction_service import TransactionService

pytestmark = pytest.mark.usefixtures("mcp_db")


def _seed_annotation_transactions() -> None:
    with get_database(read_only=False) as db:
        db.execute(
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
            ('TX_1', 'ACC001', '2026-07-01', -20.00, 20.00, 'expense',
             'Restaurant', 'DEBIT', false, 'USD', 'ofx',
             '2026-07-01', CURRENT_TIMESTAMP,
             2026, 7, 1, 3, '2026-07', '2026-Q3'),
            ('TX_2', 'ACC001', '2026-07-02', -30.00, 30.00, 'expense',
             'Grocer', 'DEBIT', false, 'USD', 'ofx',
             '2026-07-02', CURRENT_TIMESTAMP,
             2026, 7, 2, 4, '2026-07', '2026-Q3')
            """  # test input, not executing SQL
        )
        db.execute(
            """
            INSERT INTO app.transaction_tags (transaction_id, tag, applied_by)
            VALUES ('TX_RENAME', 'food', 'test')
            """  # test input, not executing SQL
        )


@pytest.mark.unit
async def test_annotation_batch_applies_all_variants(mcp_db: object) -> None:
    _seed_annotation_transactions()

    requests = [
        NoteAdd(kind="note_add", transaction_id="TX_1", text="trip"),
        TagsSet(kind="tags_set", transaction_id="TX_1", tags=["travel"]),
        SplitsSet(
            kind="splits_set",
            transaction_id="TX_2",
            splits=[
                SplitTarget(amount=Decimal("-20"), category=None),
                SplitTarget(amount=Decimal("-10"), category=None),
            ],
        ),
        TagRename(kind="tag_rename", old_name="food", new_name="dining"),
    ]
    required = await transactions_annotate_coarse(requests=requests)
    assert required.error is not None
    assert required.error.code == "mutation_confirmation_required"
    token = required.error.details["confirmation_token"]

    response = await transactions_annotate_coarse(
        requests=requests,
        confirmation_token=str(token),
    )

    assert response.data.applied_count == 4
    assert response.data.operation_id
    assert [outcome.kind for outcome in response.data.outcomes] == [
        "note_add",
        "tags_set",
        "splits_set",
        "tag_rename",
    ]
    assert all(outcome.changed for outcome in response.data.outcomes)
    assert all(
        outcome.operation_id == response.data.operation_id
        for outcome in response.data.outcomes
    )
    created_note_id = response.data.outcomes[0].target_ids[0]

    with get_database(read_only=True) as db:
        service = TransactionService(db)
        assert [note.text for note in service.list_notes("TX_1")] == ["trip"]
        assert service.list_notes("TX_1")[0].note_id == created_note_id
        assert service.list_tags("TX_1") == ["travel"]
        assert [split.amount for split in service.list_splits("TX_2")] == [
            Decimal("-20"),
            Decimal("-10"),
        ]
        assert service.list_tags("TX_RENAME") == ["dining"]
        events = service._audit.events_for_operation(  # pyright: ignore[reportPrivateUsage]  # audit verification
            response.data.operation_id
        )
        rename_parent = next(event for event in events if event.action == "tag.rename")
        rename_children = [
            event for event in events if event.action == "tag.rename_row"
        ]
        assert rename_children
        assert all(
            event.parent_audit_id == rename_parent.audit_id for event in rename_children
        )


@pytest.mark.unit
async def test_annotation_batch_non_destructive_change_needs_no_confirmation(
    mcp_db: object,
) -> None:
    _seed_annotation_transactions()

    response = await transactions_annotate_coarse(
        requests=[TagsSet(kind="tags_set", transaction_id="TX_1", tags=["travel"])]
    )

    assert response.error is None
    assert response.data.applied_count == 1


@pytest.mark.unit
async def test_note_add_and_edit_need_no_confirmation(mcp_db: object) -> None:
    _seed_annotation_transactions()

    added = await transactions_annotate_coarse(
        requests=[NoteAdd(kind="note_add", transaction_id="TX_1", text="first")]
    )
    assert added.error is None
    note_id = added.data.outcomes[0].target_ids[0]

    edited = await transactions_annotate_coarse(
        requests=[NoteEdit(kind="note_edit", note_id=note_id, text="edited")]
    )

    assert edited.error is None
    with get_database(read_only=True) as db:
        assert TransactionService(db).list_notes("TX_1")[0].text == "edited"


@pytest.mark.unit
async def test_note_delete_requires_confirmation(mcp_db: object) -> None:
    _seed_annotation_transactions()
    added = await transactions_annotate_coarse(
        requests=[NoteAdd(kind="note_add", transaction_id="TX_1", text="delete me")]
    )
    note_id = added.data.outcomes[0].target_ids[0]

    required = await transactions_annotate_coarse(
        requests=[NoteDelete(kind="note_delete", note_id=note_id)]
    )

    assert required.error is not None
    assert required.error.code == "mutation_confirmation_required"
    token = str(required.error.details["confirmation_token"])
    deleted = await transactions_annotate_coarse(
        requests=[NoteDelete(kind="note_delete", note_id=note_id)],
        confirmation_token=token,
    )
    assert deleted.error is None
    assert deleted.data.outcomes[0].target_ids == [note_id]


@pytest.mark.unit
async def test_annotation_batch_retry_is_nothing_to_do(mcp_db: object) -> None:
    _seed_annotation_transactions()
    request = [TagRename(kind="tag_rename", old_name="food", new_name="dining")]
    required = await transactions_annotate_coarse(requests=request)
    token = required.error.details["confirmation_token"]
    applied = await transactions_annotate_coarse(
        requests=request,
        confirmation_token=str(token),
    )
    assert applied.error is None

    retry = await transactions_annotate_coarse(requests=request)

    assert retry.error is not None
    assert retry.error.code == "mutation_nothing_to_do"


@pytest.mark.unit
async def test_annotation_confirmation_binds_payload_and_resolved_targets(
    mcp_db: object,
) -> None:
    _seed_annotation_transactions()
    request = [TagRename(kind="tag_rename", old_name="food", new_name="dining")]
    required = await transactions_annotate_coarse(requests=request)
    token = str(required.error.details["confirmation_token"])

    mismatched_payload = await transactions_annotate_coarse(
        requests=[TagRename(kind="tag_rename", old_name="food", new_name="travel")],
        confirmation_token=token,
    )

    assert mismatched_payload.error is not None
    assert mismatched_payload.error.code == "mutation_confirmation_mismatch"
    with get_database(read_only=True) as db:
        assert TransactionService(db).list_tags("TX_RENAME") == ["food"]


@pytest.mark.unit
async def test_annotation_confirmation_rechecks_live_entity_resolution(
    mcp_db: object,
) -> None:
    _seed_annotation_transactions()
    request = [TagRename(kind="tag_rename", old_name="food", new_name="dining")]
    required = await transactions_annotate_coarse(requests=request)
    token = str(required.error.details["confirmation_token"])
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO app.transaction_tags (transaction_id, tag, applied_by)
            VALUES ('TX_NEW', 'food', 'test')
            """
        )

    mismatched_targets = await transactions_annotate_coarse(
        requests=request,
        confirmation_token=token,
    )

    assert mismatched_targets.error is not None
    assert mismatched_targets.error.code == "mutation_confirmation_mismatch"
    with get_database(read_only=True) as db:
        service = TransactionService(db)
        assert service.list_tags("TX_RENAME") == ["food"]
        assert service.list_tags("TX_NEW") == ["food"]


@pytest.mark.unit
async def test_annotation_confirmation_rejects_state_added_before_live_preflight(
    mcp_db: object,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stale token cannot delete state added immediately before live preflight."""
    _seed_annotation_transactions()
    with get_database(read_only=False) as db:
        note = TransactionService(db).add_note("TX_1", "approved-old", actor="test")
    request = [NoteDelete(kind="note_delete", note_id=note.note_id)]
    required = await transactions_annotate_coarse(requests=request)
    token = str(required.error.details["confirmation_token"])
    original_begin = Database.begin

    def begin_after_concurrent_write(db: Database) -> None:
        db.execute(
            """
            UPDATE app.transaction_notes
               SET text = ?
             WHERE note_id = ?
            """,
            ["concurrent edit", note.note_id],
        )
        original_begin(db)

    monkeypatch.setattr(Database, "begin", begin_after_concurrent_write)

    stale = await transactions_annotate_coarse(
        requests=request,
        confirmation_token=token,
    )

    assert stale.error is not None
    assert stale.error.code == "mutation_confirmation_mismatch"
    with get_database(read_only=True) as db:
        assert [note.text for note in TransactionService(db).list_notes("TX_1")] == [
            "concurrent edit"
        ]


@pytest.mark.unit
async def test_annotation_batch_rolls_back_when_last_request_is_invalid(
    mcp_db: object,
) -> None:
    _seed_annotation_transactions()

    response = await transactions_annotate_coarse(
        requests=[
            NoteAdd(kind="note_add", transaction_id="TX_1", text="trip"),
            NoteAdd(kind="note_add", transaction_id="UNKNOWN", text="bad"),
        ]
    )

    assert response.error is not None
    with get_database(read_only=True) as db:
        assert TransactionService(db).list_notes("TX_1") == []


@pytest.mark.unit
async def test_annotation_coarse_registrar_exposes_only_batch_tool() -> None:
    server = FastMCP("test")
    register_transaction_coarse_writes(server)

    names = {
        tool.name
        for tool in await server._list_tools()  # pyright: ignore[reportPrivateUsage]  # test server inventory
    }
    assert names == {"transactions_annotate"}


@pytest.mark.unit
async def test_standard_registrar_has_no_review_aliases() -> None:
    srv = FastMCP("test")
    register_transactions_tools(srv)
    names = {t.name for t in await srv._list_tools()}  # pyright: ignore[reportPrivateUsage]
    assert names == {"transactions", "transactions_annotate"}
